package payworker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

func Reconcile(ctx context.Context, pool *pgxpool.Pool, job *river.Job[payenqueue.ReconcileArgs], onSettled OnSettledTx, status func(context.Context, string) (ChargeResult, bool, error), verifyTx func(context.Context, pgx.Tx) error) error {
	if pool == nil || job == nil || onSettled == nil || status == nil || verifyTx == nil {
		return jobs.ErrRegistry
	}
	s := settlement{pool: pool, onSettledTx: onSettled, status: status, callTimeout: defaultCallTimeout, verifyTx: verifyTx}
	return s.reconcile(ctx, job)
}

func (s settlement) reconcile(ctx context.Context, job *river.Job[payenqueue.ReconcileArgs]) error {
	id := job.Args.PaymentID
	if id != "" && !strict.ValidUUID(id) {
		return river.JobCancel(ErrRejected)
	}
	id, err := s.beginReviewInquiry(ctx, job.Args)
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
	return s.persist(ctx, id, res, alreadyCountedInquiryWrite(), nil)
}

func (s settlement) beginReviewInquiry(ctx context.Context, args payenqueue.ReconcileArgs) (string, error) {
	var payment string
	err := s.pool.QueryRow(ctx, `UPDATE app.payments p
		SET last_error_code = '`+paymentstate.ReviewCode+`', inquiry_count = inquiry_count + 1
		WHERE `+paymentstate.ReconcilableStatusSQL+`
		AND `+paymentstate.NoDisputeSQL+`
		AND (NOT $2::boolean OR (`+paymentstate.OverdueWithoutActiveJobSQL+`))
		AND payment_id = COALESCE($1::uuid, (
			SELECT p.payment_id FROM app.payments p
			WHERE `+paymentstate.ReconcilableStatusSQL+` AND `+paymentstate.OverdueWithoutActiveJobSQL+`
				AND p.last_error_code IS DISTINCT FROM '`+paymentstate.ReviewCode+`'
			ORDER BY p.created_at, p.payment_id LIMIT 1 FOR UPDATE SKIP LOCKED
		))
		RETURNING payment_id::text`, nullableText(args.PaymentID), args.OverdueOnly).Scan(&payment)
	return payment, err
}
