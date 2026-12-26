//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/examples/payments/internal/stripepay"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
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
			for _, want := range []int{10, 0} {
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
			if mode == "local" {
				var mu sync.Mutex
				var keys, forms []string
				transport := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && r.URL.Path == "/v1/account" {
						_, _ = w.Write([]byte(`{"object":"account","id":"acct_Execution"}`))
						return
					}
					mu.Lock()
					defer mu.Unlock()
					if err := r.ParseForm(); err != nil {
						t.Error(err)
					}
					keys = append(keys, r.Header.Get("Idempotency-Key"))
					forms = append(forms, r.PostForm.Encode())
					switch len(keys) {
					case 1, 2, 3:
						if r.Method != "POST" || r.URL.Path != "/v1/payment_intents" || r.PostForm.Get("amount") != "2500" || r.PostForm.Get("currency") != "usd" || r.PostForm.Get("confirm") != "false" || r.PostForm.Has("payment_method") {
							t.Errorf("unexpected create: %s %s %v", r.Method, r.URL.Path, r.PostForm)
						}
						if len(keys) == 1 {
							panic(http.ErrAbortHandler)
						}
						_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_created","amount":2500,"currency":"usd","amount_received":0,"livemode":false,"latest_charge":null,"confirmation_method":"manual","capture_method":"automatic","status":"requires_payment_method"}`))
					case 4:
						if r.Method != "POST" || r.URL.Path != "/v1/payment_intents/pi_created/confirm" || r.PostForm.Get("payment_method") != "pm_card_visa" {
							t.Errorf("unexpected confirm: %s %s %v", r.Method, r.URL.Path, r.PostForm)
						}
						var authorized bool
						if err := worker.QueryRow(ctx, `SELECT confirm_authorized_at IS NOT NULL FROM app.stripe_dispatch WHERE payment_id=$1`, spec.PaymentID).Scan(&authorized); err != nil || !authorized {
							t.Errorf("confirmation before commit: %v", err)
						}
						panic(http.ErrAbortHandler)
					case 5, 6:
						if r.Method != "GET" || r.URL.Path != "/v1/payment_intents/pi_created" {
							t.Errorf("unexpected inquiry: %s %s", r.Method, r.URL.Path)
						}
						if len(keys) == 5 {
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_created","amount":2500,"currency":"usd","amount_received":2500,"livemode":false,"latest_charge":"ch_created","status":"succeeded"}`))
					default:
						t.Error("unexpected extra request")
						w.WriteHeader(http.StatusBadRequest)
					}
				})
				keyFile := filepath.Join(t.TempDir(), "write")
				check(t, os.WriteFile(keyFile, []byte("rk_test_write"), 0o600))
				registry, err := stripepay.Worker(ctx, worker, stripepay.WorkerConfig{AccountID: stripeAccount, WriteKeyFile: keyFile}, transport, nil)
				check(t, err)
				exec := func(query string) {
					t.Helper()
					_, err := admin.Exec(ctx, query)
					check(t, err)
				}
				exec("UPDATE app.river_job SET max_attempts=1")
				done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, worker, registry) })
				retry := func(tries int, change string) {
					t.Helper()
					awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=$2 AND bool_and(state='discarded')
                        AND NOT EXISTS(SELECT FROM app.payment_facts) FROM app.river_job WHERE args->>'payment_id'=$1`, spec.PaymentID, tries)
					if change != "" {
						exec(change)
					}
					check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
						_, err := client.InsertTx(ctx, tx, payenqueue.StripeArgs{PaymentID: spec.PaymentID}, &river.InsertOpts{MaxAttempts: 1, Queue: payenqueue.StripeQueue})
						return err
					}))
				}
				retry(1, `ALTER TABLE app.stripe_intents ADD CONSTRAINT lost_create CHECK(false) NOT VALID`)
				retry(2, `ALTER TABLE app.stripe_intents DROP CONSTRAINT lost_create;
                    ALTER TABLE app.stripe_dispatch ADD CONSTRAINT before_confirmation CHECK(confirm_authorized_at IS NULL) NOT VALID`)
				retry(3, `ALTER TABLE app.stripe_dispatch DROP CONSTRAINT before_confirmation`)
				retry(4, "")
				retry(5, "")
				awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT j.state='completed' AND p.dispatch_count=1 AND p.status='succeeded' AND
                    (SELECT count(*)=1 FROM app.payment_facts WHERE payment_id=p.payment_id AND provider_charge_id='ch_created' AND evidence_source='provider_inquiry')
                    FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, spec.PaymentID)
				check(t, stop())
				mu.Lock()
				defer mu.Unlock()
				if len(keys) != 6 || keys[0] == "" || keys[0] != keys[1] || keys[0] != keys[2] || keys[3] == "" || keys[3] == keys[0] || forms[0] != forms[1] || forms[0] != forms[2] {
					t.Fatalf("request identity changed: keys=%v forms=%v", keys, forms)
				}
			}
		})
	}
}
