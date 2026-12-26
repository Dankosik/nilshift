package recovery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/paymentstate"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

func Enqueue(ctx context.Context, pool *pgxpool.Pool, accountID string, gap ingest.Gap, paymentID string) (int64, error) {
	source := stripe.Source{AccountID: accountID, Scope: "payments"}
	if err := gap.Check(ctx, pool, source.ID()); err != nil {
		return 0, err
	}
	if err := paymentstate.CheckStripe(ctx, pool, accountID); err != nil {
		return 0, err
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return 0, err
	}
	var jobID int64
	err = postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		var args payworker.ReconcileArgs
		err := tx.QueryRow(ctx, `SELECT p.payment_id FROM app.payments p
			JOIN app.stripe_intents i USING(payment_id)
			WHERE p.payment_id=$1 AND p.stripe_account=$2 AND i.account_id=$2 AND NOT i.live_mode
			AND p.created_at<$3 AND p.status IN ('uncertain','processing') AND coalesce(p.poll_until,p.pay_by)<=now()
			AND NOT EXISTS (SELECT FROM app.payment_disputes d WHERE d.payment_id=p.payment_id)
			AND NOT EXISTS (SELECT FROM app.river_job j WHERE j.id=p.river_job_id
				AND j.state NOT IN ('discarded','cancelled','completed'))
			FOR UPDATE OF p`, paymentID, accountID, gap.End).Scan(&args.PaymentID)
		if errors.Is(err, pgx.ErrNoRows) {
			return payworker.ErrRejected
		}
		if err != nil {
			return err
		}
		inserted, err := client.InsertTx(ctx, tx, args, nil)
		if err != nil {
			return err
		}
		jobID = inserted.Job.ID
		return nil
	})
	if err != nil {
		return 0, err
	}
	return jobID, nil
}
