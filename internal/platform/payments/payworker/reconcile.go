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
	claimTargetedReviewSQL = `UPDATE app.payments p
	SET last_error_code = @review,
		inquiry_count = inquiry_count + 1
	WHERE p.payment_id = @payment_id
		AND ` + paymentstate.ReconcilableStatusSQL + `
		AND ` + paymentstate.NoDisputeSQL + `
		AND (NOT @overdue_only::boolean OR (` + payenqueue.OverdueWithoutActiveJobSQL + `))
	RETURNING payment_id::text, amount_minor, currency`

	claimOldestOverdueReviewSQL = `WITH candidate AS (
		SELECT p.payment_id
		FROM app.payments p
		WHERE ` + paymentstate.ReconcilableStatusSQL + `
			AND ` + payenqueue.OverdueWithoutActiveJobSQL + `
			AND ` + paymentstate.NoDisputeSQL + `
			AND p.last_error_code IS DISTINCT FROM @review
		ORDER BY p.created_at, p.payment_id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	)
	UPDATE app.payments p
	SET last_error_code = @review,
		inquiry_count = inquiry_count + 1
	FROM candidate
	WHERE p.payment_id = candidate.payment_id
	RETURNING p.payment_id::text, p.amount_minor, p.currency`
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
	ctx context.Context,
	pool *pgxpool.Pool,
	job *river.Job[payenqueue.ReconcileArgs],
	record *SettlementRecorder,
	status func(context.Context, Inquiry) (Observation[T], bool, error),
	verifyTx func(context.Context, pgx.Tx, T) error,
) error {
	if pool == nil || job == nil || record == nil || status == nil || verifyTx == nil {
		return jobs.ErrRegistry
	}
	return reconcilePayment(ctx, pool, record, defaultCallTimeout, job, status, verifyTx)
}

func reconcilePayment[T any](
	ctx context.Context,
	pool *pgxpool.Pool,
	record *SettlementRecorder,
	callTimeout time.Duration,
	job *river.Job[payenqueue.ReconcileArgs],
	status func(context.Context, Inquiry) (Observation[T], bool, error),
	verifyTx func(context.Context, pgx.Tx, T) error,
) error {
	if job.Args.PaymentID != "" && !strict.ValidUUID(job.Args.PaymentID) {
		return river.JobCancel(ErrRejected)
	}
	expected, err := beginReviewInquiry(ctx, pool, job.Args)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	obs, found, err := inquire(ctx, callTimeout, expected, status)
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
	decision, err := persistSettlement(ctx, pool, record, write)
	if err != nil {
		return err
	}
	return decision.reconcileJobResult()
}

func beginReviewInquiry(ctx context.Context, pool *pgxpool.Pool, args payenqueue.ReconcileArgs) (Inquiry, error) {
	var payment Inquiry
	err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		var err error
		if args.PaymentID != "" {
			payment, err = claimTargetedReviewTx(ctx, tx, args.PaymentID, args.OverdueOnly)
			return err
		}
		payment, err = claimOldestOverdueReviewTx(ctx, tx)
		return err
	})
	return payment, err
}

func claimTargetedReviewTx(ctx context.Context, tx pgx.Tx, paymentID string, overdueOnly bool) (Inquiry, error) {
	if err := tx.QueryRow(ctx, paymentstate.LockForReconciliationSQL, paymentID).Scan(); err != nil {
		return Inquiry{}, err
	}
	var payment Inquiry
	err := tx.QueryRow(ctx, claimTargetedReviewSQL, pgx.StrictNamedArgs{
		"payment_id":   paymentID,
		"overdue_only": overdueOnly,
		"review":       paymentstate.ReviewCode,
	}).Scan(&payment.PaymentID, &payment.AmountMinor, &payment.Currency)
	if err != nil {
		return Inquiry{}, err
	}
	return payment, nil
}

func claimOldestOverdueReviewTx(ctx context.Context, tx pgx.Tx) (Inquiry, error) {
	var payment Inquiry
	err := tx.QueryRow(ctx, claimOldestOverdueReviewSQL, pgx.StrictNamedArgs{
		"review": paymentstate.ReviewCode,
	}).Scan(&payment.PaymentID, &payment.AmountMinor, &payment.Currency)
	if err != nil {
		return Inquiry{}, err
	}
	return payment, nil
}
