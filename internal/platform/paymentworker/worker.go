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
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const (
	nonFinalPaymentSQL  = "status NOT IN ('" + string(paymentstate.StatusSucceeded) + "', '" + string(paymentstate.StatusDeclined) + "')"
	automaticPaymentSQL = nonFinalPaymentSQL + " AND last_error_code IS DISTINCT FROM '" + paymentstate.ReviewCode + "'"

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

type Outcome struct {
	EventID          string
	TenantID         string
	PaymentID        string
	ReservationID    string
	OrderID          string
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
	EvidenceSource   string
	DecidedAt        time.Time
}

type OnSettledTx func(ctx context.Context, tx pgx.Tx, o Outcome) error

func RecordFactTx(ctx context.Context, tx pgx.Tx, o Outcome) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.payment_facts
		(event_id, payment_id, tenant_id, reservation_id, order_id, outcome,
		 provider_name, provider_charge_id, decline_code, evidence_source, decided_at)
		VALUES (@event_id, @payment_id, @tenant_id, @reservation_id, @order_id, @outcome,
			@provider_name, @provider_charge_id, @decline_code, @evidence_source, @decided_at)`, pgx.StrictNamedArgs{
		"event_id":           o.EventID,
		"payment_id":         o.PaymentID,
		"tenant_id":          o.TenantID,
		"reservation_id":     o.ReservationID,
		"order_id":           o.OrderID,
		"outcome":            string(o.Status),
		"provider_name":      nullableText(o.ProviderName),
		"provider_charge_id": nullableText(o.ProviderChargeID),
		"decline_code":       nullableText(o.DeclineCode),
		"evidence_source":    o.EvidenceSource,
		"decided_at":         o.DecidedAt.UTC(),
	})
	return err
}

func nullableText(s string) *string {
	if s == "" {
		return nil
	}
	return new(s)
}

type Worker struct {
	river.WorkerDefaults[payenqueue.Args]
	Pool        *pgxpool.Pool
	Gateway     Gateway
	OnSettledTx OnSettledTx
	CallTimeout time.Duration
	bridge      bool
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Gateway == nil || w.OnSettledTx == nil ||
		w.CallTimeout < 0 || w.CallTimeout > maxCallTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

type dispatchSnapshot struct {
	status        paymentstate.Status
	dispatchCount int64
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
	if row.status == paymentstate.StatusSucceeded || row.status == paymentstate.StatusDeclined || row.markedForReview {
		return nil
	}

	if row.status == paymentstate.StatusProcessing && row.pollingEnded {
		return nil
	}
	var retryUntil time.Time
	if row.status == paymentstate.StatusUncertain || row.status == paymentstate.StatusProcessing {
		res, exists, inqErr := w.settlement().inquire(ctx, row.id)
		if inqErr != nil || !exists {
			return w.recordUnconfirmed(ctx, row.id, job.ID, inquiryAttempt)
		}
		until, permitsRetry := res.redispatchUntil(row.id)
		if row.status != paymentstate.StatusUncertain || !permitsRetry {
			return w.applyResult(ctx, job, res, inquiryAttempt)
		}
		retryUntil = until
		if err := w.recordAttempt(ctx, row.id, job.ID, inquiryAttempt, ""); err != nil {
			return err
		}
	}

	decision, err := w.claimDispatch(ctx, row, job.ID, retryUntil)
	if err != nil {
		return err
	}
	switch decision {
	case dispatchExpired:
		return w.settlePreSendDecline(ctx, job, row.id, "expired_before_dispatch")
	case dispatchMissingToken:
		return w.settlePreSendDecline(ctx, job, row.id, "payment_token_missing")
	case dispatchClaimed:
	default:
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.CallTimeout, defaultCallTimeout))
	res, chargeErr := w.Gateway.Charge(callCtx, ChargeRequest{
		PaymentID:     row.id,
		ReservationID: row.reservationID,
		AmountMinor:   row.amountMinor,
		Currency:      row.currency,
		PaymentToken:  row.token,
	})
	cancel()
	if chargeErr != nil {
		return w.recordUnconfirmed(ctx, row.id, job.ID, dispatchAttempt)
	}
	return w.applyResult(ctx, job, res, dispatchAttempt)
}

func (w *Worker) settlePreSendDecline(ctx context.Context, job *river.Job[payenqueue.Args], paymentID, code string) error {
	return w.settlement().persist(ctx, paymentID, ChargeResult{Status: StatusDeclined, DeclineCode: code},
		settlementWrite{evidenceSource: EvidencePreSendRejected}, job)
}

func (w *Worker) applyResult(ctx context.Context, job *river.Job[payenqueue.Args], res ChargeResult, kind attemptKind) error {
	return w.settlement().persist(ctx, job.Args.PaymentID, res, providerWrite(kind), job)
}

func (w *Worker) loadRow(ctx context.Context, id string) (paymentRow, error) {
	r := paymentRow{id: id}
	var dbStatus string
	err := w.Pool.QueryRow(ctx, `SELECT reservation_id::text,
		amount_minor, currency, COALESCE(payment_token, ''), status,
		dispatch_count, last_error_code IS NOT DISTINCT FROM '`+paymentstate.ReviewCode+`',
		COALESCE(poll_until, pay_by) <= clock_timestamp()
		FROM app.payments WHERE payment_id = $1`, id).Scan(
		&r.reservationID, &r.amountMinor,
		&r.currency, &r.token, &dbStatus, &r.dispatchCount, &r.markedForReview, &r.pollingEnded,
	)
	if err != nil {
		return paymentRow{}, err
	}
	r.status = paymentstate.Status(dbStatus)
	return r, nil
}

type dispatchDecision uint8

const (
	dispatchSkipped dispatchDecision = iota
	dispatchExpired
	dispatchMissingToken
	dispatchClaimed
)

func (w *Worker) claimDispatch(ctx context.Context, row paymentRow, jobID int64, retryUntil time.Time) (dispatchDecision, error) {
	decision := dispatchSkipped
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		var err error
		decision, err = claimDispatchTx(ctx, tx, row, jobID, retryUntil)
		return err
	})
	return decision, err
}

func claimDispatchTx(ctx context.Context, tx pgx.Tx, row paymentRow, jobID int64, retryUntil time.Time) (dispatchDecision, error) {
	tag, err := tx.Exec(ctx, `SELECT FROM app.payments p
			WHERE payment_id = $1 AND status = $2 AND dispatch_count = $3 AND `+automaticPaymentSQL+`
			AND `+paymentstate.NoDisputeSQL+`
			FOR UPDATE`, row.id, string(row.status), row.dispatchCount)
	if err != nil || tag.RowsAffected() == 0 {
		return dispatchSkipped, err
	}
	fresh := row.status == paymentstate.StatusPending && row.dispatchCount == 0
	if !fresh && (row.status != paymentstate.StatusUncertain || retryUntil.IsZero() || row.token == "") {
		return dispatchSkipped, ErrUnconfirmed
	}
	if row.token == "" {
		var expired bool
		err := tx.QueryRow(ctx, "SELECT pay_by <= clock_timestamp() FROM app.payments WHERE payment_id = $1", row.id).Scan(&expired)
		if err != nil {
			return dispatchSkipped, err
		}
		if expired {
			return dispatchExpired, nil
		}
		return dispatchMissingToken, nil
	}
	tag, err = tx.Exec(ctx, `UPDATE app.payments
			SET status = '`+string(paymentstate.StatusUncertain)+`', dispatch_count = dispatch_count + 1,
				uncertain_since = COALESCE(uncertain_since, clock_timestamp()), river_job_id = $2
			WHERE payment_id = $1 AND pay_by > clock_timestamp()
				AND ($3 OR $4::timestamptz > clock_timestamp())
				AND payment_token = $5`, row.id, jobID, fresh, retryUntil, row.token)
	if err != nil {
		return dispatchSkipped, err
	}
	if tag.RowsAffected() == 1 {
		return dispatchClaimed, nil
	}
	if !fresh {
		return dispatchSkipped, ErrUnconfirmed
	}
	return dispatchExpired, nil
}

type attemptKind string

const (
	dispatchAttempt attemptKind = EvidenceProviderDirect
	inquiryAttempt  attemptKind = EvidenceProviderInquiry
)

func (kind attemptKind) inquiryIncrement() int64 {
	if kind == inquiryAttempt {
		return 1
	}
	return 0
}

func (w *Worker) recordUnconfirmed(ctx context.Context, id string, jobID int64, kind attemptKind) error {
	if err := w.recordAttempt(ctx, id, jobID, kind, ErrUnconfirmed); err != nil {
		return err
	}
	return ErrUnconfirmed
}

func (w *Worker) recordAttempt(ctx context.Context, id string, jobID int64, kind attemptKind, reason reasonError) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET inquiry_count = inquiry_count + $3,
				last_error_code = COALESCE(NULLIF($4, ''), last_error_code), river_job_id = $2
			WHERE payment_id = $1 AND `+automaticPaymentSQL,
			id, jobID, kind.inquiryIncrement(), string(reason))
		return err
	})
}
