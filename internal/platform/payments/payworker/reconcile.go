package payworker

import (
	"context"
	"errors"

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

// Observation pairs a provider ChargeResult with adapter-specific proof T
// verified inside the settlement transaction by Reconcile.
type Observation[T any] struct {
	Result ChargeResult
	Proof  T
}

// Reconcile claims a targeted or oldest overdue reconcilable payment, marks it
// for review while incrementing inquiry_count, queries provider status with
// status, verifies Proof inside the write transaction via verifyTx, and
// persists the resulting settlement decision.
func Reconcile[T any](
	ctx context.Context, pool *pgxpool.Pool, job *river.Job[payenqueue.ReconcileArgs], record *SettlementRecorder,
	status func(context.Context, Inquiry) (Observation[T], bool, error),
	verifyTx func(context.Context, pgx.Tx, T) error,
) error {
	if pool == nil || job == nil || record == nil || status == nil || verifyTx == nil {
		return jobs.ErrRegistry
	}
	s := settlement{pool: pool, record: record, callTimeout: defaultCallTimeout}
	return reconcilePayment(ctx, s, job, status, verifyTx)
}

func (s settlement) reconcile(ctx context.Context, job *river.Job[payenqueue.ReconcileArgs]) error {
	status := func(ctx context.Context, expected Inquiry) (Observation[struct{}], bool, error) {
		res, found, err := s.status(ctx, expected)
		return Observation[struct{}]{Result: res}, found, err
	}
	return reconcilePayment(ctx, s, job, status, nil)
}

func reconcilePayment[T any](
	ctx context.Context, s settlement, job *river.Job[payenqueue.ReconcileArgs],
	status func(context.Context, Inquiry) (Observation[T], bool, error),
	verifyTx func(context.Context, pgx.Tx, T) error,
) error {
	id := job.Args.PaymentID
	if id != "" && !strict.ValidUUID(id) {
		return river.JobCancel(ErrRejected)
	}
	expected, err := s.beginReviewInquiry(ctx, job.Args)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	obs, found, err := inquire(ctx, s.callTimeout, expected, status)
	if ctxerr.Canceled(ctx, err) {
		return context.Canceled
	}
	if err != nil || !found {
		return river.JobCancel(ErrUnconfirmed)
	}
	write := settlementWrite{
		paymentID:      expected.PaymentID,
		result:         obs.Result,
		evidenceSource: EvidenceProviderInquiry,
	}
	if verifyTx != nil {
		write.verifyTx = func(ctx context.Context, tx pgx.Tx) error {
			return verifyTx(ctx, tx, obs.Proof)
		}
	}
	return s.persist(ctx, write)
}

func (s settlement) beginReviewInquiry(ctx context.Context, args payenqueue.ReconcileArgs) (Inquiry, error) {
	var payment Inquiry
	err := postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		if args.PaymentID != "" {
			if err := tx.QueryRow(ctx, paymentstate.LockForReconciliationSQL, args.PaymentID).Scan(); err != nil {
				return err
			}
		}
		return tx.QueryRow(ctx, `UPDATE app.payments p
		SET last_error_code = $3, inquiry_count = inquiry_count + 1
		WHERE `+paymentstate.ReconcilableStatusSQL+`
		AND `+paymentstate.NoDisputeSQL+`
		AND (NOT $2::boolean OR (`+payenqueue.OverdueWithoutActiveJobSQL+`))
		AND payment_id = COALESCE($1::uuid, (
			SELECT p.payment_id FROM app.payments p
			WHERE `+paymentstate.ReconcilableStatusSQL+` AND `+payenqueue.OverdueWithoutActiveJobSQL+`
				AND p.last_error_code IS DISTINCT FROM $3
			ORDER BY p.created_at, p.payment_id LIMIT 1 FOR UPDATE SKIP LOCKED
		))
		RETURNING payment_id::text, amount_minor, currency`, nullableText(args.PaymentID), args.OverdueOnly, paymentstate.ReviewCode).
			Scan(&payment.PaymentID, &payment.AmountMinor, &payment.Currency)
	})
	return payment, err
}
