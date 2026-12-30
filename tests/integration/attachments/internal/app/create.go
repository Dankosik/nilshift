package app

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/attachments/internal/api"
	"example.com/backend/tests/integration/attachments/internal/objectkey"
)

var uploadReceipt = idempotency.JSON[intent, api.Created]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated}

type intent struct {
	Ticket string `json:"ticketId"`
	File   struct {
		Filename string `json:"filename"`
		Sha256   string `json:"sha256"`
		Size     int64  `json:"size"`
	} `json:"file"`
}

func (s *server) CreateUpload(w http.ResponseWriter, r *http.Request, ticket api.Identifier, _ api.CreateUploadParams) {
	caller, key, ok := httpcommand.Begin(s.writes, w, r)
	if !ok {
		return
	}
	if !strict.ValidUUID(ticket) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	a, err := s.ticketAuthor(ctx, caller, ticket)
	if err != nil {
		problem(ctx, w, err)
		return
	}
	file, ok := web.Decode[api.UploadRequest](w, r, min(s.maxBytes, 4096))
	if !ok {
		return
	}
	req := intent{Ticket: ticket, File: file}
	created, err := s.create(ctx, caller, a, key, req)
	if err != nil {
		problem(ctx, w, err)
		return
	}
	w.Header().Set("Location", uploadStatusPathV1(created.UploadID))
	web.JSON(w, uploadReceipt.HTTPStatus, created)
}

func uploadStatusPathV1(id string) string {
	return "/v1/uploads/" + id
}

func uploadContentPathV1(id string) string {
	return uploadStatusPathV1(id) + "/content"
}

func validateUploadMetadata(file api.UploadRequest) ([]byte, error) {
	sum, err := base64.StdEncoding.Strict().DecodeString(file.Sha256)
	if err != nil || len(sum) != sha256.Size || len(file.Sha256) != base64.StdEncoding.EncodedLen(sha256.Size) ||
		file.Size <= 0 || strings.TrimSpace(file.Filename) == "" || utf8.RuneCountInString(file.Filename) > 255 || !strict.CleanText(file.Filename) {
		return nil, web.StatusError(http.StatusBadRequest)
	}
	return sum, nil
}

func (s *server) create(parent context.Context, caller identity.Access, a author, key string, req intent) (api.Created, error) {
	sum, err := validateUploadMetadata(req.File)
	if err != nil {
		return api.Created{}, err
	}
	created, _, err := command.Run(parent, s.db, command.Op[api.Created]{
		Scope:       idempotency.Scope{TenantID: a.tenant, PrincipalID: a.account, Operation: "uploads.create", Key: key},
		Observation: command.Observation{LogMessage: "create upload", Denied: []error{hidden, web.StatusError(http.StatusServiceUnavailable), web.StatusError(http.StatusRequestEntityTooLarge)}},
		CheckBeforeLookup: func() error {
			if !strict.ValidUUID(a.tenant) || !strict.ValidUUID(a.account) {
				return hidden
			}
			return nil
		},
		PrepareCandidateTx: func(ctx context.Context, tx pgx.Tx) (api.Created, idempotency.Receipt, error) {
			var now time.Time
			err := tx.QueryRow(ctx, `SELECT clock_timestamp()`+authorJoin+authorWhere+`
 AND m.ticket_id=$3 AND a.tenant_id=$4 AND a.account_id=$5 FOR SHARE OF a,m`,
				caller.Issuer, caller.Subject, req.Ticket, a.tenant, a.account).Scan(&now)
			if err != nil {
				return api.Created{}, idempotency.Receipt{}, conceal(err)
			}
			id := uuid.New().String()
			result := api.Created{UploadID: id, ExpiresAt: now.UTC().Add(s.lifetime), UploadPath: uploadContentPathV1(id)}
			receipt, err := uploadReceipt.Encode(req, result)
			return result, receipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, created api.Created, _ time.Time) error {
			if !s.acceptUploads {
				return web.StatusError(http.StatusServiceUnavailable)
			}
			if req.File.Size > s.newUploadBytes {
				return web.StatusError(http.StatusRequestEntityTooLarge)
			}
			objectKey := objectkey.Prefix + a.tenant + "/" + uuid.New().String()
			_, err := tx.Exec(ctx, `INSERT INTO app.attachment_upload
 (tenant_id,upload_id,ticket_id,created_by,object_key,expected_size,expected_sha256,display_name,created_at,expires_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, a.tenant, created.UploadID, req.Ticket, a.account, objectKey, req.File.Size, sum,
				req.File.Filename, created.ExpiresAt.Add(-s.lifetime), created.ExpiresAt)
			return err
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (api.Created, error) {
			return req.replay(ctx, db, caller, saved)
		},
	})
	return created, err
}

func (req intent) replay(ctx context.Context, db idempotency.RowQuerier, caller identity.Access, saved idempotency.Receipt) (api.Created, error) {
	result, err := uploadReceipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(result.UploadID) ||
		result.ExpiresAt.IsZero() || result.UploadPath != uploadContentPathV1(result.UploadID) {
		return api.Created{}, idempotency.ErrUnresolved
	}
	var stored intent
	var expected []byte
	err = db.QueryRow(ctx, "SELECT u.ticket_id,u.display_name,u.expected_size,u.expected_sha256"+uploadJoin,
		caller.Issuer, caller.Subject, result.UploadID).
		Scan(&stored.Ticket, &stored.File.Filename, &stored.File.Size, &expected)
	if err != nil {
		return api.Created{}, conceal(err)
	}
	stored.File.Sha256 = base64.StdEncoding.EncodeToString(expected)
	original, err := uploadReceipt.DecodeIntent(saved)
	if err != nil || !strict.ValidUUID(original.Ticket) || original != stored {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if _, err := validateUploadMetadata(original.File); err != nil {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if req != original {
		return api.Created{}, idempotency.ErrMismatch
	}
	return result, nil
}

func mapError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: err}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: err}
	case errors.Is(err, hidden):
		return postgres.Result{Outcome: "denied", Cause: "hidden", Err: err}
	case errors.Is(err, web.StatusError(http.StatusServiceUnavailable)):
		return postgres.Result{Outcome: "denied", Cause: "admission_closed", Err: err}
	case errors.Is(err, web.StatusError(http.StatusRequestEntityTooLarge)):
		return postgres.Result{Outcome: "denied", Cause: "size_limit", Err: err}
	case errors.Is(err, errUploadExpired):
		return postgres.Result{Outcome: "conflict", Cause: "expired", Err: err}
	case errors.Is(err, web.StatusError(http.StatusConflict)):
		return postgres.Result{Outcome: "conflict", Cause: "state", Err: err}
	default:
		_, outcome, cause := postgres.TechnicalOutcome(ctx, err)
		return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
	}
}
