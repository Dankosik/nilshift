// Package payworker executes payment settlement and reconciliation River jobs,
// recording immutable settlement facts, optional transactional outbox
// publications, and conflict disputes.
package payworker

import (
	"cmp"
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
	defaultCallTimeout = 5 * time.Second
	maxCallTimeout     = 7 * time.Second

	declinePaymentTokenMissing   = "payment_token_missing"
	declineExpiredBeforeDispatch = "expired_before_dispatch"

	loadPaymentRowSQL = `SELECT
		reservation_id::text,
		amount_minor,
		currency,
		COALESCE(payment_token, ''),
		status,
		dispatch_count,
		last_error_code IS NOT DISTINCT FROM $2,
		COALESCE(poll_until, pay_by) <= clock_timestamp()
	FROM app.payments
	WHERE payment_id = $1`

	lockPendingDispatchSQL = `SELECT FROM app.payments p
	WHERE payment_id = $1
		AND status = 'pending'
		AND dispatch_count = 0
		AND last_error_code IS DISTINCT FROM $2
		AND COALESCE(payment_token, '') = $3
		AND ` + paymentstate.NoDisputeSQL + `
	FOR UPDATE`

	markDispatchStartedSQL = `UPDATE app.payments
	SET status = 'uncertain',
		dispatch_count = 1,
		uncertain_since = clock_timestamp(),
		river_job_id = $2
	WHERE payment_id = $1 AND pay_by > clock_timestamp()`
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

func (w *Worker) callTimeout() time.Duration {
	return cmp.Or(w.CallTimeout, defaultCallTimeout)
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

type claimAction uint8

const (
	claimSkip claimAction = iota
	claimReject
	claimProceed
)

type dispatchClaim struct {
	action      claimAction
	declineCode string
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
	case row.status.IsReconcilable():
		return w.poll(ctx, row.charge.inquiry(), job.ID)
	default:
		return ErrUnconfirmed
	}
}

func (w *Worker) poll(ctx context.Context, expected Inquiry, jobID int64) error {
	result, found, err := inquire(ctx, w.callTimeout(), expected, w.Gateway.Status)
	if ctxerr.Canceled(ctx, err) {
		return context.Canceled
	}
	if err != nil || !found {
		result = ChargeResult{Status: StatusInsufficient}
	}
	return w.persistForJob(ctx, providerWrite(expected.PaymentID, result, InquiryAttempt, &jobID))
}

func (w *Worker) dispatch(ctx context.Context, req ChargeRequest, jobID int64) error {
	claim, err := w.claimDispatch(ctx, req, jobID)
	if err != nil {
		return err
	}
	switch claim.action {
	case claimSkip:
		return nil
	case claimReject:
		return w.persistForJob(ctx, preSendRejection(req.PaymentID, jobID, claim.declineCode))
	case claimProceed:
		callCtx, cancel := context.WithTimeout(ctx, w.callTimeout())
		result, err := w.Gateway.Charge(callCtx, req)
		cancel()
		if ctxerr.Canceled(ctx, err) {
			return context.Canceled
		}
		if err != nil {
			result = ChargeResult{Status: StatusInsufficient}
		}
		return w.persistForJob(ctx, providerWrite(req.PaymentID, result, DirectAttempt, &jobID))
	default:
		return ErrUnconfirmed
	}
}

func (w *Worker) persistForJob(ctx context.Context, write settlementWrite) error {
	decision, err := persistSettlement(ctx, w.Pool, w.Recorder, write)
	if err != nil {
		return err
	}
	return decision.JobResult()
}

func (w *Worker) reconcile(ctx context.Context, job *river.Job[payenqueue.ReconcileArgs]) error {
	status := func(ctx context.Context, expected Inquiry) (Observation[struct{}], bool, error) {
		res, found, err := w.Gateway.Status(ctx, expected)
		return Observation[struct{}]{Result: res}, found, err
	}
	return reconcilePayment(ctx, w.Pool, w.Recorder, w.callTimeout(), job, status, nil)
}

func (w *Worker) loadRow(ctx context.Context, id string) (paymentRow, error) {
	r := paymentRow{charge: ChargeRequest{PaymentID: id}}
	err := w.Pool.QueryRow(ctx, loadPaymentRowSQL, id, paymentstate.ReviewCode).Scan(
		&r.charge.ReservationID,
		&r.charge.AmountMinor,
		&r.charge.Currency,
		&r.charge.PaymentToken,
		&r.status,
		&r.dispatchCount,
		&r.underReview,
		&r.pollingEnded,
	)
	if err != nil {
		return paymentRow{}, err
	}
	return r, nil
}

func (w *Worker) claimDispatch(ctx context.Context, req ChargeRequest, jobID int64) (dispatchClaim, error) {
	var claim dispatchClaim
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, lockPendingDispatchSQL,
			req.PaymentID, paymentstate.ReviewCode, req.PaymentToken).Scan()
		if errors.Is(err, pgx.ErrNoRows) {
			claim = dispatchClaim{action: claimSkip}
			return nil
		}
		if err != nil {
			return err
		}
		if req.PaymentToken == "" {
			claim = dispatchClaim{action: claimReject, declineCode: declinePaymentTokenMissing}
			return nil
		}
		tag, err := tx.Exec(ctx, markDispatchStartedSQL, req.PaymentID, jobID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			claim = dispatchClaim{action: claimReject, declineCode: declineExpiredBeforeDispatch}
			return nil
		}
		claim = dispatchClaim{action: claimProceed}
		return nil
	})
	if err != nil {
		return dispatchClaim{}, err
	}
	return claim, nil
}
