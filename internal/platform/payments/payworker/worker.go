// Package payworker executes payment settlement and reconciliation River jobs,
// recording immutable settlement facts, optional transactional outbox
// publications, and conflict disputes.
package payworker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// EvidenceProviderDirect marks an outcome returned directly from an outbound charge call.
	EvidenceProviderDirect = "provider_direct"
	// EvidenceProviderInquiry marks an outcome confirmed via a provider status inquiry.
	EvidenceProviderInquiry = "provider_inquiry"
	// EvidenceOperatorVerified marks an outcome verified by an operator with provider charge proof.
	EvidenceOperatorVerified = "operator_verified"
	// EvidenceOperatorAsserted marks an operator-asserted decline without provider charge proof.
	EvidenceOperatorAsserted = "operator_asserted"
	// EvidencePreSendRejected marks a decline decided before any provider dispatch (e.g., expired or missing token).
	EvidencePreSendRejected = "pre_send_rejected"

	defaultCallTimeout = 5 * time.Second
	maxCallTimeout     = 7 * time.Second
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	// ErrRejected cancels or rejects malformed, missing, or invalid payment requests.
	ErrRejected reasonError = "payment_rejected"
	// ErrProviderAccess reports provider authentication or authorization failure.
	ErrProviderAccess reasonError = "payment_provider_access"
	// ErrUnconfirmed reports a missing or inconclusive provider status requiring retry or reconciliation.
	ErrUnconfirmed reasonError = "payment_unconfirmed"
	// ErrInvalidReply reports a conflicting or structurally invalid provider response.
	ErrInvalidReply reasonError = "payment_invalid_reply"
)

// Worker executes payment_settle_v1 River jobs against a Gateway and persists
// settlement outcomes via Recorder.
type Worker struct {
	river.WorkerDefaults[payenqueue.Args]
	Pool     *pgxpool.Pool
	Gateway  Gateway
	Recorder *SettlementRecorder
	// CallTimeout bounds Gateway Charge and Status calls (max 7s); zero defaults to 5s.
	CallTimeout time.Duration
}

// ValidateWorker checks that Pool, Gateway, Recorder, and CallTimeout are valid.
func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Gateway == nil || w.Recorder == nil ||
		w.CallTimeout < 0 || w.CallTimeout > maxCallTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

type dispatchSnapshot struct {
	status        paymentstate.Status
	dispatchCount int64
	underReview   bool
}

func (s dispatchSnapshot) beforeFirstDispatch() bool {
	return s.status == paymentstate.StatusPending && s.dispatchCount == 0
}

type paymentRow struct {
	dispatchSnapshot
	charge       ChargeRequest
	pollingEnded bool
}

// Work settles one payment job: claims first-time dispatch by transitioning
// pending rows to uncertain before calling Gateway.Charge, or polls
// Gateway.Status for uncertain/processing rows until poll_until expires.
// Terminal and under-review payments complete as a no-op.
func (w *Worker) Work(ctx context.Context, job *river.Job[payenqueue.Args]) error {
	if w.ValidateWorker() != nil {
		return jobs.ErrRegistry
	}
	if !strict.ValidUUID(job.Args.PaymentID) {
		return river.JobCancel(ErrRejected)
	}
	row, err := w.loadRow(ctx, job.Args.PaymentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return river.JobCancel(ErrRejected)
	}
	if err != nil {
		return err
	}
	switch {
	case row.underReview || row.status.IsFinal():
		return nil
	case row.beforeFirstDispatch():
		return w.dispatch(ctx, row.charge, job.ID)
	case row.status == paymentstate.StatusProcessing && row.pollingEnded:
		return nil
	case row.status == paymentstate.StatusUncertain || row.status == paymentstate.StatusProcessing:
		expected := Inquiry{
			PaymentID:   row.charge.PaymentID,
			AmountMinor: row.charge.AmountMinor,
			Currency:    row.charge.Currency,
		}
		return w.settlement().poll(ctx, expected, job.ID)
	default:
		return ErrUnconfirmed
	}
}

func (s settlement) poll(ctx context.Context, expected Inquiry, jobID int64) error {
	result, found, err := inquire(ctx, s.callTimeout, expected, s.status)
	if ctxerr.Canceled(ctx, err) {
		return context.Canceled
	}
	if err != nil || !found {
		result = ChargeResult{Status: StatusInsufficient}
	}
	return s.persist(ctx, providerWrite(expected.PaymentID, result, InquiryAttempt, &jobID))
}

func (w *Worker) dispatch(ctx context.Context, req ChargeRequest, jobID int64) error {
	decline, err := w.claimDispatch(ctx, req, jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	s := w.settlement()
	if decline != "" {
		return s.persist(ctx, preSendRejection(req.PaymentID, jobID, decline))
	}
	callCtx, cancel := context.WithTimeout(ctx, s.callTimeout)
	result, err := w.Gateway.Charge(callCtx, req)
	cancel()
	if ctxerr.Canceled(ctx, err) {
		return context.Canceled
	}
	if err != nil {
		result = ChargeResult{Status: StatusInsufficient}
	}
	return s.persist(ctx, providerWrite(req.PaymentID, result, DirectAttempt, &jobID))
}

func (w *Worker) loadRow(ctx context.Context, id string) (paymentRow, error) {
	r := paymentRow{charge: ChargeRequest{PaymentID: id}}
	err := w.Pool.QueryRow(ctx, `SELECT reservation_id::text,
		amount_minor, currency, COALESCE(payment_token, ''), status,
		dispatch_count, last_error_code IS NOT DISTINCT FROM $2,
		COALESCE(poll_until, pay_by) <= clock_timestamp()
		FROM app.payments WHERE payment_id = $1`, id, paymentstate.ReviewCode).Scan(
		&r.charge.ReservationID, &r.charge.AmountMinor, &r.charge.Currency, &r.charge.PaymentToken,
		&r.status, &r.dispatchCount, &r.underReview, &r.pollingEnded,
	)
	if err != nil {
		return paymentRow{}, err
	}
	return r, nil
}

func (w *Worker) claimDispatch(ctx context.Context, req ChargeRequest, jobID int64) (string, error) {
	var decline string
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT FROM app.payments p WHERE payment_id=$1 AND status='pending'
			AND dispatch_count=0 AND last_error_code IS DISTINCT FROM $2
			AND COALESCE(payment_token, '')=$3 AND `+paymentstate.NoDisputeSQL+`
			FOR UPDATE`, req.PaymentID, paymentstate.ReviewCode, req.PaymentToken).Scan()
		if err != nil {
			return err
		}
		if req.PaymentToken == "" {
			decline = "payment_token_missing"
			return nil
		}
		tag, err := tx.Exec(ctx, `UPDATE app.payments SET status='uncertain', dispatch_count=1,
			uncertain_since=clock_timestamp(), river_job_id=$2
			WHERE payment_id=$1 AND pay_by>clock_timestamp()`, req.PaymentID, jobID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			decline = "expired_before_dispatch"
		}
		return nil
	})
	return decline, err
}
