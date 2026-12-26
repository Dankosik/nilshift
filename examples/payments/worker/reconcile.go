package payworker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/service/strict"
)

type ReconcileArgs struct {
	PaymentID string `json:"payment_id,omitempty"`
}

func (ReconcileArgs) Kind() string { return "payment_reconcile_v1" }

func (ReconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: payenqueue.Queue}
}

func Reconcile(ctx context.Context, pool *pgxpool.Pool, job *river.Job[ReconcileArgs], onSettled OnSettledTx, status func(context.Context, string) (ChargeResult, bool, error)) error {
	if pool == nil || job == nil || onSettled == nil || status == nil {
		return jobs.ErrRegistry
	}
	s := settlement{pool: pool, onSettledTx: onSettled, status: status, callTimeout: defaultCallTimeout}
	return s.reconcile(ctx, job)
}

func (s settlement) reconcile(ctx context.Context, job *river.Job[ReconcileArgs]) error {
	id := job.Args.PaymentID
	if id != "" && !strict.ValidUUID(id) {
		return river.JobCancel(ErrRejected)
	}
	id, err := s.beginReviewInquiry(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	res, found, err := s.inquire(ctx, id)
	if err != nil || !found {
		return river.JobCancel(ErrUnconfirmed)
	}
	return s.persist(ctx, id, res, settlementWrite{evidenceSource: EvidenceProviderInquiry}, nil)
}

func (s settlement) beginReviewInquiry(ctx context.Context, id string) (string, error) {
	const reconcilableStatusesSQL = "('" + string(paymentstate.StatusUncertain) + "', '" + string(paymentstate.StatusProcessing) + "')"
	var payment string
	err := s.pool.QueryRow(ctx, `UPDATE app.payments
		SET last_error_code = '`+paymentstate.ReviewCode+`', inquiry_count = inquiry_count + 1
		WHERE status IN `+reconcilableStatusesSQL+`
		AND NOT EXISTS (SELECT FROM app.payment_disputes d WHERE d.payment_id = payments.payment_id)
		AND payment_id = COALESCE($1::uuid, (
			SELECT p.payment_id FROM app.payments p
			WHERE p.status IN `+reconcilableStatusesSQL+` AND COALESCE(p.poll_until, p.pay_by) <= now()
				AND p.last_error_code IS DISTINCT FROM '`+paymentstate.ReviewCode+`'
				AND NOT EXISTS (SELECT FROM app.river_job j WHERE j.id = p.river_job_id
					AND j.state NOT IN ('discarded', 'cancelled', 'completed'))
			ORDER BY p.created_at, p.payment_id LIMIT 1 FOR UPDATE SKIP LOCKED
		))
		RETURNING payment_id::text`, nullableText(id)).Scan(&payment)
	return payment, err
}
