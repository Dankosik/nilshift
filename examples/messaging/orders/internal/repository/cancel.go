package repository

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const (
	CancelOperation    = "cancel_draft"
	cancelWriteTimeout = 1350 * time.Millisecond
)

var (
	ErrNotFound        = errors.New("draft not found")
	ErrForbidden       = errors.New("draft access denied")
	errReplayDenied    = fmt.Errorf("draft replay: %w", ErrForbidden)
	ErrExpired         = errors.New("draft expired")
	ErrVersionConflict = errors.New("draft version conflict")
	ErrInvalidInput    = errors.New("invalid draft cancel input")
	ErrInvariant       = errors.New("unexpected draft revision")
)

type CancelIntent struct {
	DraftID          string `json:"draftId"`
	ExpectedRevision int64  `json:"expectedRevision"`
}

func (i CancelIntent) Valid() bool {
	return strict.ValidUUID(i.DraftID) && i.ExpectedRevision >= 1 && i.ExpectedRevision < math.MaxInt64
}

type CancelRequest struct {
	TenantID    string
	PrincipalID string
	Key         string
	Intent      CancelIntent
	CanOrder    func(uuid.UUID) bool
}

func (r CancelRequest) Scope() idempotency.Scope {
	return idempotency.Scope{
		TenantID:    r.TenantID,
		PrincipalID: r.PrincipalID,
		Operation:   CancelOperation,
		Key:         r.Key,
	}
}

type CancelResponse struct {
	DraftID  string `json:"draftId"`
	Status   string `json:"status"`
	Revision int64  `json:"revision"`
}

const cancelAuthSQL = `SELECT principal_id, product_id
	FROM app.order_draft
	WHERE tenant_id=$1 AND draft_id=$2`

var cancelReceipt = idempotency.JSON[CancelIntent, CancelResponse]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusOK}

var cancelObservation = command.Observation{LogMessage: "cancel draft", Unknown: ErrUnknown, Denied: []error{ErrForbidden}, Unavailable: ErrUnavailable}

func (s Store) cancelDB() postgres.Operation {
	return postgres.DefaultWriteBudget().Operation(postgres.Observer{
		Pool: s.Pool, Message: "orders cancel postgres", MapError: mapCancelError, MapCommit: mapCancelCommit,
	})
}

func (s Store) Cancel(parent context.Context, req CancelRequest) (CancelResponse, idempotency.Outcome, error) {
	return command.Run(parent, s.cancelDB(), command.Op[CancelResponse]{
		Scope: req.Scope(), Observation: cancelObservation,
		CheckBeforeLookup: func() error {
			if req.CanOrder == nil || !strict.ValidUUID(req.TenantID) || !strict.ValidUUID(req.PrincipalID) {
				return ErrForbidden
			}
			if !strict.ValidUUID(req.Key) || !req.Intent.Valid() {
				return ErrInvalidInput
			}
			if s.Pool == nil {
				return ErrUnavailable
			}
			return nil
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (CancelResponse, idempotency.Receipt, error) {
			resp := CancelResponse{DraftID: req.Intent.DraftID, Status: "cancelled", Revision: req.Intent.ExpectedRevision + 1}
			receipt, err := cancelReceipt.Encode(req.Intent, resp)
			return resp, receipt, err
		},
		ApplyWinnerTx: req.cancelTx,
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (CancelResponse, error) {
			return replayCancel(ctx, db, req, saved)
		},
	})
}

func (req CancelRequest) cancelTx(ctx context.Context, tx pgx.Tx, candResp CancelResponse) error {
	var productID uuid.UUID
	var status string
	var revision int64
	err := tx.QueryRow(ctx, `SELECT product_id, status, revision
		FROM app.order_draft
		WHERE tenant_id=$1 AND draft_id=$2 AND principal_id=$3
		FOR UPDATE`, req.TenantID, req.Intent.DraftID, req.PrincipalID).Scan(&productID, &status, &revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if !req.CanOrder(productID) {
		return ErrForbidden
	}
	if status == "expired" {
		return ErrExpired
	}
	if status != "draft" || revision != req.Intent.ExpectedRevision {
		return ErrVersionConflict
	}
	var nextRevision int64
	err = tx.QueryRow(ctx, `UPDATE app.order_draft
		SET status='cancelled', revision=revision+1
		WHERE tenant_id=$1 AND draft_id=$2 AND principal_id=$3
		  AND status='draft' AND revision=$4 AND expires_at > clock_timestamp()
		RETURNING revision`,
		req.TenantID, req.Intent.DraftID, req.PrincipalID, req.Intent.ExpectedRevision).Scan(&nextRevision)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrExpired
	}
	if err != nil {
		return err
	}
	if nextRevision != candResp.Revision {
		return ErrInvariant
	}
	return nil
}

func replayCancel(ctx context.Context, db idempotency.RowQuerier, req CancelRequest, saved idempotency.Receipt) (CancelResponse, error) {
	resp, err := cancelReceipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(resp.DraftID) || resp.Status != "cancelled" || resp.Revision < 2 {
		return CancelResponse{}, idempotency.ErrUnresolved
	}
	if err := authorizeSavedDraft(ctx, db, req, resp.DraftID); err != nil {
		return CancelResponse{}, err
	}
	original, err := cancelReceipt.DecodeIntent(saved)
	if err != nil || !original.Valid() || original.DraftID != resp.DraftID || original.ExpectedRevision+1 != resp.Revision {
		return CancelResponse{}, idempotency.ErrUnresolved
	}
	if req.Intent.DraftID != resp.DraftID {
		if err := authorizeTargetDraft(ctx, db, req, req.Intent.DraftID); err != nil {
			return CancelResponse{}, err
		}
	}
	if req.Intent != original {
		return CancelResponse{}, idempotency.ErrMismatch
	}
	return resp, nil
}

func authorizeTargetDraft(ctx context.Context, db idempotency.RowQuerier, req CancelRequest, draftID string) error {
	var ownerID, productID uuid.UUID
	err := db.QueryRow(ctx, cancelAuthSQL, req.TenantID, draftID).Scan(&ownerID, &productID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if ownerID.String() != req.PrincipalID {
		return ErrNotFound
	}
	if !req.CanOrder(productID) {
		return ErrForbidden
	}
	return nil
}

func authorizeSavedDraft(ctx context.Context, db idempotency.RowQuerier, req CancelRequest, draftID string) error {
	err := authorizeTargetDraft(ctx, db, req, draftID)
	if errors.Is(err, ErrNotFound) || errors.Is(err, ErrForbidden) {
		return errReplayDenied
	}
	return err
}

func mapCancelCommit(err error) postgres.Result {
	_, cause := postgres.Classify(context.Background(), err)
	if errors.Is(err, postgres.ErrCommitAborted) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return postgres.Result{Outcome: "aborted", Cause: cause, Err: err}
		}
		return postgres.Result{Outcome: "aborted", Cause: cause, Err: errors.Join(ErrUnavailable, err)}
	}
	return postgres.Result{Outcome: "outcome_unknown", Cause: cause, Err: errors.Join(ErrUnknown, err)}
}

func mapCancelError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: errors.Join(ErrUnknown, err)}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: idempotency.ErrMismatch}
	case errors.Is(err, errReplayDenied):
		return postgres.Result{Outcome: "denied", Cause: "replay_denied", Err: errReplayDenied}
	case errors.Is(err, ErrForbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: ErrForbidden}
	case errors.Is(err, ErrNotFound):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: ErrNotFound}
	case errors.Is(err, ErrExpired):
		return postgres.Result{Outcome: "conflict", Cause: "expired", Err: ErrExpired}
	case errors.Is(err, ErrVersionConflict):
		return postgres.Result{Outcome: "conflict", Cause: "version_conflict", Err: ErrVersionConflict}
	case errors.Is(err, ErrInvariant):
		return postgres.Result{Outcome: "failed", Cause: "invariant", Err: ErrInvariant}
	}
	kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	switch kind {
	case postgres.Canceled:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.Canceled}
	case postgres.Timeout:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.DeadlineExceeded}
	case postgres.Unavailable, postgres.Target:
		return postgres.Result{Outcome: "unavailable", Cause: cause, Err: errors.Join(ErrUnavailable, err)}
	default:
		return postgres.Result{Outcome: "failed", Cause: cause, Err: err}
	}
}
