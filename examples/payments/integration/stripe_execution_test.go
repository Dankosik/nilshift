//go:build integration

package integration_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

const stripeAccount = "acct_Execution"

func TestStripeProfile(t *testing.T) {
	ctx := t.Context()
	for mode, plan := range map[string]migrate.Options{"local": payments.StripeLocalMigrations(), "events": payments.StripeEventsMigrations()} {
		t.Run(mode, func(t *testing.T) {
			c := pgtest.Start(t)
			c.Prepare(t, "paystripe", "app,worker")
			plan.Config = c.Config("paystripe_migrator")
			for _, want := range []int{9, 0} {
				if got, err := migrate.Run(ctx, plan); err != nil || got != want {
					t.Fatalf("applied %d, want %d, err=%v", got, want, err)
				}
			}
			app := openPool(t, "paystripe", c.Config("paystripe_app"))
			worker := openWorkerPool(t, "paystripe", c.Config("paystripe_worker"))
			admin := connectAdmin(t, ctx, c.AdminDSN("paystripe"))
			if paymentstate.CheckStripe(ctx, app, stripeAccount) == nil {
				t.Fatal("started without account")
			}
			_, err := admin.Exec(ctx, "INSERT INTO app.stripe_profile(account_id) VALUES ($1)", stripeAccount)
			check(t, err)
			check(t, paymentstate.CheckStripe(ctx, app, stripeAccount))
			check(t, paymentstate.CheckStripe(ctx, worker, stripeAccount))
			if paymentstate.CheckStripe(ctx, worker, "acct_other") == nil {
				t.Fatal("wrong account allowed")
			}
			if _, err := worker.Exec(ctx, "UPDATE app.stripe_profile SET account_id='acct_other'"); err == nil {
				t.Fatal("worker switched profile")
			}
			client, err := enqueue.NewInserter()
			check(t, err)
			spec := payenqueue.Spec{PaymentID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
				OrderID: uuid.NewV7().String(), ReservationID: uuid.NewV7().String(), PaymentToken: "tok_stripe_visa", Currency: "USD", AmountMinor: 2500, PayBy: time.Now().Add(time.Hour)}
			start := func(account, token string) error {
				return postgres.Transact(ctx, app, func(tx pgx.Tx) error {
					s := spec
					s.PaymentToken = token
					_, err := payenqueue.StartStripeTx(ctx, tx, client, s, account)
					return err
				})
			}
			if !errors.Is(start(stripeAccount, "tok_client"), payenqueue.ErrInvalid) || start("acct_other", spec.PaymentToken) == nil {
				t.Fatal("accepted a different token or account")
			}
			check(t, start(stripeAccount, spec.PaymentToken))
			if _, err := payworker.LocalWorker(ctx, worker, 1, payworker.DemoGateway{}); err == nil {
				t.Fatal("demo worker admitted to Stripe")
			}
			var intact bool
			check(t, admin.QueryRow(ctx, `SELECT p.status='pending' AND p.dispatch_count=0 AND p.stripe_account=$2 AND j.queue='stripe_payments'
                AND j.kind='stripe_settle_v1' AND j.attempt=0 FROM app.payments p JOIN app.river_job j ON j.args->>'payment_id'=p.payment_id::text
                WHERE p.payment_id=$1`, spec.PaymentID, stripeAccount).Scan(&intact))
			if !intact {
				t.Fatal("Stripe payment was not isolated")
			}
		})
	}
}
