package payworker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const (
	EvidenceProviderDirect   = "provider_direct"
	EvidenceProviderInquiry  = "provider_inquiry"
	EvidenceOperatorVerified = "operator_verified"
	EvidenceOperatorAsserted = "operator_asserted"
	EvidencePreSendRejected  = "pre_send_rejected"

	defaultCallTimeout = 5 * time.Second
	maxCallTimeout     = 7 * time.Second
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrRejected     reasonError = "payment_rejected"
	ErrUnconfirmed  reasonError = "payment_unconfirmed"
	ErrInvalidReply reasonError = "payment_invalid_reply"
)

type Worker struct {
	river.WorkerDefaults[payenqueue.Args]
	Pool        *pgxpool.Pool
	Gateway     Gateway
	Recorder    *SettlementRecorder
	CallTimeout time.Duration
}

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
}

func (s dispatchSnapshot) beforeFirstDispatch() bool {
	return s.status == paymentstate.StatusPending && s.dispatchCount == 0
}

type paymentRow struct {
	id            string
	reservationID string
	dispatchSnapshot
	currency, token string
	amountMinor     int64
	markedForReview bool
	pollingEnded    bool
}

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
	if row.status.IsFinal() || row.markedForReview {
		return nil
	}

	if row.status == paymentstate.StatusProcessing && row.pollingEnded {
		return nil
	}
	s := w.settlement()
	if row.status == paymentstate.StatusUncertain || row.status == paymentstate.StatusProcessing {
		res, exists, err := inquire(ctx, s.callTimeout, Inquiry{PaymentID: row.id, AmountMinor: row.amountMinor, Currency: row.currency}, s.status)
		if interrupted(ctx, err) {
			return context.Canceled
		}
		if err != nil || !exists {
			res = ChargeResult{Status: StatusInsufficient}
		}
		return s.persist(ctx, row.id, res, providerWrite(InquiryAttempt), &job.ID)
	}
	if !row.beforeFirstDispatch() {
		return ErrUnconfirmed
	}
	decline, err := w.claimDispatch(ctx, row, job.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if decline != "" {
		return s.persist(ctx, row.id, ChargeResult{Status: StatusDeclined, DeclineCode: decline},
			settlementWrite{evidenceSource: EvidencePreSendRejected}, &job.ID)
	}
	callCtx, cancel := context.WithTimeout(ctx, s.callTimeout)
	res, chargeErr := w.Gateway.Charge(callCtx, ChargeRequest{
		PaymentID:     row.id,
		ReservationID: row.reservationID,
		AmountMinor:   row.amountMinor,
		Currency:      row.currency,
		PaymentToken:  row.token,
	})
	cancel()
	if interrupted(ctx, chargeErr) {
		return context.Canceled
	}
	if chargeErr != nil {
		res = ChargeResult{Status: StatusInsufficient}
	}
	return s.persist(ctx, row.id, res, providerWrite(DirectAttempt), &job.ID)
}

func interrupted(ctx context.Context, err error) bool {
	return ctx.Err() == context.Canceled && (errors.Is(err, context.Canceled) || errors.Is(err, context.Cause(ctx)))
}

func (w *Worker) loadRow(ctx context.Context, id string) (paymentRow, error) {
	r := paymentRow{id: id}
	err := w.Pool.QueryRow(ctx, `SELECT reservation_id::text,
		amount_minor, currency, COALESCE(payment_token, ''), status,
		dispatch_count, last_error_code IS NOT DISTINCT FROM '`+paymentstate.ReviewCode+`',
		COALESCE(poll_until, pay_by) <= clock_timestamp()
		FROM app.payments WHERE payment_id = $1`, id).Scan(
		&r.reservationID, &r.amountMinor,
		&r.currency, &r.token, &r.status, &r.dispatchCount, &r.markedForReview, &r.pollingEnded,
	)
	if err != nil {
		return paymentRow{}, err
	}
	return r, nil
}

func (w *Worker) claimDispatch(ctx context.Context, row paymentRow, jobID int64) (string, error) {
	var decline string
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `SELECT FROM app.payments p WHERE payment_id=$1 AND status='pending'
			AND dispatch_count=0 AND last_error_code IS DISTINCT FROM $2 AND COALESCE(payment_token, '')=$3 AND `+paymentstate.NoDisputeSQL+`
			FOR UPDATE`, row.id, paymentstate.ReviewCode, row.token)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return pgx.ErrNoRows
		}
		if row.token == "" {
			decline = "payment_token_missing"
			return nil
		}
		tag, err = tx.Exec(ctx, `UPDATE app.payments SET status='uncertain', dispatch_count=1,
			uncertain_since=clock_timestamp(), river_job_id=$2
			WHERE payment_id=$1 AND pay_by>clock_timestamp()`, row.id, jobID)
		if tag.RowsAffected() == 0 {
			decline = "expired_before_dispatch"
		}
		return err
	})
	return decline, err
}
