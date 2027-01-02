// Package recovery enqueues overdue reconciliation jobs for test-mode Stripe
// payments affected by a verified webhook delivery gap.
package recovery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/internal/platform/payments/job"
	"example.com/backend/internal/platform/payments/state"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

// Enqueue verifies gap against the test-mode Stripe webhook source and
// app.stripe_profile, locks paymentID if it is an overdue, undisputed,
// test-mode (NOT live_mode) payment created before gap.End with no active job,
// and enqueues an overdue reconciliation River job, returning its job ID.
func Enqueue(ctx context.Context, pool *pgxpool.Pool, accountID string, gap ingest.Gap, paymentID string) (int64, error) {
	source := stripe.Source{AccountID: accountID, Scope: paymentstate.StripeWebhookScope}
	if err := gap.Check(ctx, pool, source.ID()); err != nil {
		return 0, err
	}
	if err := paymentstate.CheckStripe(ctx, pool, accountID); err != nil {
		return 0, err
	}
	var jobID int64
	err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, paymentstate.LockForReconciliationSQL, paymentID).Scan()
		if errors.Is(err, pgx.ErrNoRows) {
			return payworker.ErrRejected
		}
		if err != nil {
			return err
		}
		var id string
		err = tx.QueryRow(ctx, `SELECT p.payment_id FROM app.payments p
			JOIN app.stripe_intents i USING(payment_id)
			WHERE p.payment_id=$1 AND p.stripe_account=$2 AND i.account_id=$2 AND NOT i.live_mode
			AND p.created_at<$3 AND `+paymentstate.ReconcilableStatusSQL+` AND `+payenqueue.OverdueWithoutActiveJobSQL+`
			AND `+paymentstate.NoDisputeSQL, paymentID, accountID, gap.End).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return payworker.ErrRejected
		}
		if err != nil {
			return err
		}
		jobID, err = payenqueue.ReconcileOverdueTx(ctx, tx, id)
		return err
	})
	if err != nil {
		return 0, err
	}
	return jobID, nil
}
