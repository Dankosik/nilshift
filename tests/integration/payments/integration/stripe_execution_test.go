//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/payments/payenqueue"
	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
	"example.com/backend/tests/integration/payments/internal/demo"
	"example.com/backend/tests/integration/payments/internal/svc"
)

const stripeAccount = "acct_Execution"

func assembleStripe[C jobs.Settings](t *testing.T, pool *pgxpool.Pool, config C, command jobs.Command[C]) (*jobs.Registry, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), command.StartupTimeout)
	defer cancel()
	var registry *jobs.Registry
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		assemble, err := command.Prepare(ctx, config, life)
		if err != nil {
			return err
		}
		registry, err = assemble(ctx, pool, life)
		return err
	})
	t.Cleanup(func() {
		resources.Stop()
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		check(t, resources.Close(cleanup))
	})
	return registry, err
}

type stripeRoundTrip func(*http.Request) (*http.Response, error)

func (send stripeRoundTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	return send(req)
}

func stripeWriteFailures(t *testing.T, c *pgtest.Cluster, app, worker *pgxpool.Pool, admin *pgx.Conn, client *river.Client[pgx.Tx]) {
	t.Helper()
	ctx := t.Context()
	_, err := admin.Exec(ctx, "TRUNCATE app.payments, app.river_job CASCADE")
	check(t, err)
	start := func(amount int64) string {
		t.Helper()
		spec := payenqueue.Spec{
			PaymentID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
			OrderID: uuid.NewV7().String(), ReservationID: uuid.NewV7().String(), PaymentToken: payenqueue.StripeTestToken,
			Currency: "USD", AmountMinor: amount, PayBy: time.Now().Add(time.Hour),
		}
		check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
			_, err := payenqueue.StartStripeTx(ctx, tx, client, spec, stripeAccount)
			return err
		}))
		return spec.PaymentID
	}
	invalid, denied, changed := start(49), start(1200), start(1500)
	conflict, incomplete := start(1700), start(1800)
	editor := connectAdmin(t, ctx, c.AdminDSN("paystripe"))
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=2")
	check(t, err)
	var invalidCreates, confirms atomic.Int32
	transport := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/account":
			_, _ = w.Write([]byte(`{"object":"account","id":"` + stripeAccount + `"}`))
		case "POST /v1/payment_intents":
			switch r.FormValue("amount") {
			case "49":
				invalidCreates.Add(1)
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"type":"invalid_request_error","code":"amount_too_small","param":"amount","message":"private_price"}}`))
				return
			case "1500":
				if _, err := editor.Exec(r.Context(), "UPDATE app.payments SET amount_minor=1600 WHERE payment_id=$1", changed); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_changed","amount":1500,"currency":"usd","amount_received":0,"livemode":false,"confirmation_method":"manual","capture_method":"automatic","status":"requires_payment_method"}`))
				return
			case "1700":
				_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_conflict","amount":1701,"currency":"usd","amount_received":0,"livemode":false,"confirmation_method":"manual","capture_method":"automatic","status":"requires_payment_method"}`))
				return
			case "1800":
				_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_incomplete","amount":1800,"currency":"usd","amount_received":0,"confirmation_method":"manual","capture_method":"automatic","status":"requires_payment_method"}`))
				return
			}
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_order","amount":1200,"currency":"usd","amount_received":0,"livemode":false,"confirmation_method":"manual","capture_method":"automatic","status":"requires_payment_method"}`))
		case "POST /v1/payment_intents/pi_order/confirm":
			confirms.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"type":"invalid_request_error","message":"private_denial"}}`))
		case "GET /v1/payment_intents/pi_order":
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_order","amount":1200,"currency":"usd","livemode":false,"status":"requires_payment_method"}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	})
	var cutoff time.Time
	bounded := stripeRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Idempotency-Key") == "create:"+invalid {
			if deadline, ok := r.Context().Deadline(); !ok || deadline.After(cutoff) {
				t.Error("creation retry outlives the original Stripe idempotency window")
			}
		}
		return transport.RoundTrip(r)
	})
	keyFile := filepath.Join(t.TempDir(), "write")
	check(t, os.WriteFile(keyFile, []byte("rk_test_write"), 0o600))
	cfg := stripepay.WorkerConfig{AccountID: stripeAccount, WriteKeyFile: keyFile}
	registry, err := assembleStripe(t, worker, cfg, stripepay.WorkerCommand(payworker.LocalSettlement(), bounded))
	check(t, err)
	_, err = admin.Exec(ctx, `UPDATE app.payments SET status='uncertain', uncertain_since=now()-interval '23:59:56' WHERE payment_id=$1`, invalid)
	check(t, err)
	cutoff = time.Now().Add(4 * time.Second)
	done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, worker, registry) })
	awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=5 AND bool_and(finalized_at IS NOT NULL)
		FROM app.river_job WHERE queue='stripe_payments'`)
	check(t, stop())
	var correct bool
	check(t, admin.QueryRow(ctx, `SELECT count(*)=5 AND bool_and(CASE p.payment_id
		WHEN $1 THEN j.state='cancelled' AND j.errors[1]->>'error' IS NOT DISTINCT FROM 'JobCancelError: payment_rejected' AND p.status='uncertain'
			AND p.dispatch_count=0 AND p.outcome_event_id IS NULL
		WHEN $2 THEN j.state='discarded' AND j.errors[1]->>'error' IS NOT DISTINCT FROM 'payment_provider_access'
			AND p.dispatch_count=1 AND p.inquiry_count=1 AND p.status='uncertain' AND p.outcome_event_id IS NULL
		WHEN $3 THEN j.state='completed' AND p.status='uncertain' AND p.dispatch_count=0 AND p.outcome_event_id IS NULL
			AND p.last_error_code IS NOT DISTINCT FROM 'payment_review'
			AND EXISTS (SELECT FROM app.stripe_dispatch WHERE payment_id=$3 AND confirm_authorized_at IS NULL AND stop_reason='changed_terms')
		WHEN $4 THEN j.state='cancelled' AND j.attempt=1 AND p.status='uncertain' AND p.dispatch_count=0 AND p.outcome_event_id IS NULL
			AND p.last_error_code IS NOT DISTINCT FROM 'payment_review'
			AND NOT EXISTS (SELECT FROM app.stripe_intents WHERE payment_id=$4)
			AND EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$4 AND observed_status='conflict' AND provider_name='stripe')
		WHEN $5 THEN j.state='discarded' AND j.attempt=2 AND j.errors[1]->>'error' IS NOT DISTINCT FROM 'payment_unconfirmed'
			AND p.status='uncertain' AND p.dispatch_count=0 AND p.outcome_event_id IS NULL
			AND NOT EXISTS (SELECT FROM app.stripe_intents WHERE payment_id=$5)
			AND NOT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$5)
		ELSE false END)
		FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id`, invalid, denied, changed, conflict, incomplete).Scan(&correct))
	if !correct || invalidCreates.Load() != 1 || confirms.Load() != 1 {
		t.Fatalf("unexpected Stripe outcomes: correct=%t invalid creates=%d confirms=%d", correct, invalidCreates.Load(), confirms.Load())
	}
}

func TestStripeProfile(t *testing.T) {
	t.Parallel()
	for mode, plan := range map[string]migrate.Options{"local": payments.StripeLocalMigrations(), "events": payments.StripeEventsMigrations()} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c := pgtest.Start(t)
			c.Prepare(t, "paystripe", "app,worker,webhook")
			plan.Config = c.Config("paystripe_migrator")
			steps := 8
			if mode == "events" {
				steps = 10
			}
			for _, want := range []int{steps, 0} {
				if got, err := migrate.Run(ctx, plan); err != nil || got != want {
					t.Fatalf("applied %d, want %d, err=%v", got, want, err)
				}
			}
			app := openPool(t, "paystripe", c.Config("paystripe_app"))
			workerConfig := c.Config("paystripe_worker")
			workerConfig.LockTimeoutMillis, workerConfig.StatementTimeoutMillis = 5000, 6000
			worker := openWorkerPool(t, "paystripe", workerConfig)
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
			checkDemoAdmission(t, worker, mode, false)
			client, err := enqueue.NewInserter()
			check(t, err)
			spec := payenqueue.Spec{
				PaymentID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
				OrderID: uuid.NewV7().String(), ReservationID: uuid.NewV7().String(), PaymentToken: "tok_stripe_visa", Currency: "USD", AmountMinor: 2500, PayBy: time.Now().Add(time.Hour),
			}
			oversized := spec
			oversized.AmountMinor = 1_000_000_000_000
			err = postgres.Transact(ctx, app, func(tx pgx.Tx) error {
				_, err := payenqueue.StartStripeTx(ctx, tx, client, oversized, stripeAccount)
				return err
			})
			if !errors.Is(err, payenqueue.ErrInvalid) {
				t.Fatalf("oversized Stripe card amount: %v", err)
			}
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
			var intact bool
			check(t, admin.QueryRow(ctx, `SELECT p.status='pending' AND p.dispatch_count=0 AND p.stripe_account=$2 AND j.queue='stripe_payments'
                AND j.kind='stripe_settle_v1' AND j.attempt=0 FROM app.payments p JOIN app.river_job j ON j.args->>'payment_id'=p.payment_id::text
                WHERE p.payment_id=$1`, spec.PaymentID, stripeAccount).Scan(&intact))
			if !intact {
				t.Fatal("Stripe payment was not isolated")
			}
			if mode == "local" {
				stripeRecovery(t, app, worker, admin, spec, client)
				stripeWriteFailures(t, c, app, worker, admin, client)
				verifySeparateDatabase(t, c, spec, client)
			} else {
				stripeCompetition(t, app, worker, admin, spec, client)
			}
		})
	}
}

func stripeRecovery(t *testing.T, app, worker *pgxpool.Pool, admin *pgx.Conn, spec payenqueue.Spec, client *river.Client[pgx.Tx]) {
	ctx := t.Context()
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
			if r.Method != http.MethodPost || r.URL.Path != "/v1/payment_intents" || r.PostForm.Get("amount") != "2500" || r.PostForm.Get("currency") != "usd" || r.PostForm.Get("confirm") != "false" || r.PostForm.Has("payment_method") {
				t.Errorf("unexpected create: %s %s %v", r.Method, r.URL.Path, r.PostForm)
			}
			if len(keys) == 1 {
				panic(http.ErrAbortHandler)
			}
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_created","amount":2500,"currency":"usd","amount_received":0,"livemode":false,"latest_charge":null,"confirmation_method":"manual","capture_method":"automatic","status":"requires_payment_method"}`))
		case 4:
			if r.Method != http.MethodPost || r.URL.Path != "/v1/payment_intents/pi_created/confirm" || r.PostForm.Get("payment_method") != "pm_card_visa" {
				t.Errorf("unexpected confirm: %s %s %v", r.Method, r.URL.Path, r.PostForm)
			}
			var authorized bool
			if err := worker.QueryRow(ctx, `SELECT confirm_authorized_at IS NOT NULL FROM app.stripe_dispatch WHERE payment_id=$1`, spec.PaymentID).Scan(&authorized); err != nil || !authorized {
				t.Errorf("confirmation before commit: %v", err)
			}
			panic(http.ErrAbortHandler)
		case 5, 6, 7:
			if r.Method != http.MethodGet || r.URL.Path != "/v1/payment_intents/pi_created" {
				t.Errorf("unexpected inquiry: %s %s", r.Method, r.URL.Path)
			}
			if len(keys) == 5 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if len(keys) == 6 {
				_, _ = w.Write([]byte(`{"status":"requires_action"}`))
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
	registry, err := assembleStripe(t, worker, stripepay.WorkerConfig{AccountID: stripeAccount, WriteKeyFile: keyFile}, stripepay.WorkerCommand(payworker.LocalSettlement(), transport))
	check(t, err)
	exec := func(query string) {
		t.Helper()
		_, err := admin.Exec(ctx, query)
		check(t, err)
	}
	exec("UPDATE app.river_job SET max_attempts=1")
	probes := make(chan func(context.Context) bool, 1)
	runner := jobs.Runner{BeforeIntake: func(_ context.Context, ready func(context.Context) bool) error {
		probes <- ready
		return nil
	}}
	done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return runner.Run(ctx, worker, registry) })
	retry := func(tries int, change string) {
		t.Helper()
		awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=$2 AND bool_and(state='discarded')
                        AND NOT EXISTS(SELECT FROM app.payment_facts) FROM app.river_job WHERE args->>'payment_id'=$1`, spec.PaymentID, tries)
		if change != "" {
			exec(change)
		}
		if tries == 3 {
			var resumable bool
			check(t, admin.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.stripe_intents i
                JOIN app.stripe_dispatch d USING(payment_id) JOIN app.payments p USING(payment_id)
                WHERE payment_id=$1 AND intent_id='pi_created' AND d.confirm_authorized_at IS NULL
                AND d.stop_reason IS NULL AND p.dispatch_count=0 AND p.status='uncertain')`, spec.PaymentID).Scan(&resumable))
			if !resumable {
				t.Fatal("failed confirmation authorization lost the unconfirmed intent")
			}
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
	retry(6, "")
	awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT j.state='completed' AND p.dispatch_count=1 AND p.status='succeeded' AND
                    (SELECT count(*)=1 FROM app.payment_facts WHERE payment_id=p.payment_id AND provider_charge_id='ch_created' AND evidence_source='provider_inquiry')
                    FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, spec.PaymentID)
	var inquiries int
	check(t, admin.QueryRow(ctx, "SELECT inquiry_count FROM app.payments WHERE payment_id=$1", spec.PaymentID).Scan(&inquiries))
	if inquiries != 3 {
		t.Errorf("got %d inquiries, want outage, incomplete action and success", inquiries)
	}
	var ready func(context.Context) bool
	select {
	case ready = <-probes:
	default:
		t.Fatal("Stripe execution did not expose readiness")
	}
	if !ready(ctx) {
		t.Fatal("Stripe worker not ready after settlement")
	}
	exec("REVOKE UPDATE (confirm_authorized_at) ON app.stripe_dispatch FROM paystripe_worker")
	if ready(ctx) {
		t.Fatal("Stripe worker ready without confirmation access")
	}
	exec("GRANT UPDATE (confirm_authorized_at) ON app.stripe_dispatch TO paystripe_worker")
	if !ready(ctx) {
		t.Fatal("Stripe worker did not recover confirmation access")
	}
	check(t, stop())
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 7 || keys[0] == "" || keys[0] != keys[1] || keys[0] != keys[2] || keys[3] == "" || keys[3] == keys[0] || forms[0] != forms[1] || forms[0] != forms[2] {
		t.Fatalf("request identity changed: keys=%v forms=%v", keys, forms)
	}
}

func verifySeparateDatabase(t *testing.T, c *pgtest.Cluster, spec payenqueue.Spec, client *river.Client[pgx.Tx]) {
	ctx := t.Context()
	c.Prepare(t, "payments", "app,worker")
	plan := payments.LocalMigrations()
	plan.Config = c.Config("payments_migrator")
	_, err := migrate.Run(ctx, plan)
	check(t, err)
	demoPool := openPool(t, "payments", c.Config("payments_app"))
	worker := openWorkerPool(t, "payments", c.Config("payments_worker"))
	check(t, postgres.Transact(ctx, demoPool, func(tx pgx.Tx) error {
		_, err := payenqueue.StartTx(ctx, tx, client, spec)
		return err
	}))
	transport := stripeTransport(t, func(http.ResponseWriter, *http.Request) { t.Error("wrong database reached Stripe") })
	key := filepath.Join(t.TempDir(), "write")
	check(t, os.WriteFile(key, []byte("rk_test_write"), 0o600))
	if _, err := assembleStripe(t, worker, stripepay.WorkerConfig{AccountID: stripeAccount, WriteKeyFile: key}, stripepay.WorkerCommand(payworker.LocalSettlement(), transport)); err == nil {
		t.Fatal("Stripe worker admitted to demo")
	}
	for _, pair := range [][2]string{{"payments", "paystripe_worker"}, {"paystripe", "payments_worker"}} {
		cfg := c.Config(pair[1])
		target, cancel := context.WithTimeout(ctx, 5*time.Second)
		pool, err := postgres.NewWorkerPool(target, pair[0], cfg)
		cancel()
		if pool != nil {
			pool.Close()
		}
		if !errors.Is(err, postgres.ErrConfig) {
			t.Fatalf("cross-profile login err=%v", err)
		}
	}
	var untouched bool
	check(t, worker.QueryRow(ctx, `SELECT p.status='pending' AND j.attempt=0 AND j.kind='payment_settle_v1'
        FROM app.payments p JOIN app.river_job j ON j.args->>'payment_id'=p.payment_id::text WHERE p.payment_id=$1`, spec.PaymentID).Scan(&untouched))
	if !untouched {
		t.Fatal("Stripe worker consumed demo work")
	}
	checkDemoAdmission(t, worker, "local", true)
}

func checkDemoAdmission(t *testing.T, pool *pgxpool.Pool, mode string, allowed bool) {
	t.Helper()
	assemble := payworker.LocalSettlement().Register
	if mode == "events" {
		assemble = outcome.Settlement().Register
	}
	registry, err := assemble(t.Context(), pool, 1, demo.Gateway{})
	check(t, err)
	prepared := errors.New("stop before claiming work")
	runner := jobs.Runner{BeforeIntake: func(context.Context, func(context.Context) bool) error { return prepared }}
	err = runner.Run(t.Context(), pool, registry)
	if allowed && !errors.Is(err, prepared) || !allowed && !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("demo worker admission in %s mode: allowed=%v, got %v", mode, allowed, err)
	}
}

func stripeCompetition(t *testing.T, app, worker *pgxpool.Pool, admin *pgx.Conn, spec payenqueue.Spec, client *river.Client[pgx.Tx]) {
	ctx := t.Context()
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := admin.Exec(ctx, query, args...)
		check(t, err)
	}
	start := func() string {
		t.Helper()
		s := spec
		s.PaymentID = uuid.NewV7().String()
		s.ReservationID = uuid.NewV7().String()
		check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
			_, err := payenqueue.StartStripeTx(ctx, tx, client, s, stripeAccount)
			return err
		}))
		return s.PaymentID
	}
	bind := func(id, intent string) {
		t.Helper()
		exec("UPDATE app.payments SET status='uncertain',uncertain_since=now() WHERE payment_id=$1", id)
		check(t, postgres.Transact(ctx, worker, func(tx pgx.Tx) error {
			if err := stripepay.BindTx(ctx, tx, stripehook.Source{AccountID: stripeAccount}, id, intent); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "INSERT INTO app.stripe_dispatch(payment_id) VALUES($1)", id)
			return err
		}))
	}
	again := func() {
		t.Helper()
		check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
			_, err := client.InsertTx(ctx, tx, payenqueue.StripeArgs{PaymentID: spec.PaymentID}, &river.InsertOpts{MaxAttempts: 1, Queue: payenqueue.StripeQueue})
			return err
		}))
	}
	expired, aged, disputed := start(), start(), start()
	crossing, lateFailure, lateAction := start(), start(), start()
	bind(crossing, "pi_crossing")
	bind(lateFailure, "pi_late_failure")
	bind(lateAction, "pi_late_action")
	exec("UPDATE app.river_job SET state='pending' WHERE args->>'payment_id' IN ($1,$2,$3)", crossing, lateFailure, lateAction)
	bind(expired, "pi_expired")
	exec("UPDATE app.payments SET pay_by=now(), payment_token=NULL WHERE payment_id=$1", expired)
	exec("UPDATE app.payments SET status='uncertain',uncertain_since=now()-interval '25 hours' WHERE payment_id=$1", aged)
	bind(disputed, "pi_disputed")
	check(t, postgres.Transact(ctx, worker, func(tx pgx.Tx) error {
		_, err := payworker.ApplyInquiryTx(ctx, tx, disputed, payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"}, &payworker.SettlementRecorder{})
		return err
	}))
	local, err := svc.NewStripe(app, stripeAccount)
	check(t, err)
	check(t, local.CheckAccess(ctx))
	actor := svc.Actor{TenantID: spec.TenantID, PrincipalID: spec.PrincipalID}
	request := svc.StartRequest{ReservationID: uuid.NewV7().String(), OrderID: spec.OrderID, AmountMinor: 2500, Currency: "USD", PaymentToken: "tok_stripe_visa"}
	key := uuid.NewV7().String()
	action, _, err := local.StartPayment(ctx, actor, key, request)
	check(t, err)
	request.PaymentToken = "pm_other"
	if _, _, err := local.StartPayment(ctx, actor, key, request); !errors.Is(err, svc.ErrInvalid) {
		t.Fatalf("replayed client token: %v", err)
	}
	bind(action.PaymentID, "pi_action")
	exec("UPDATE app.river_job SET max_attempts=1")
	exec("ALTER TABLE app.payment_facts ADD CONSTRAINT lost_local_commit CHECK(false) NOT VALID")
	var creates, posts, reads atomic.Int32
	recorder, err := outcome.NewSettlementRecorder()
	check(t, err)
	firstCreating := make(chan struct{})
	confirming := make(chan struct{})
	observed := make(chan struct{})
	release := make(chan struct{})
	transport := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
		const success = `{"object":"payment_intent","id":"pi_race","amount":2500,"currency":"usd","amount_received":2500,"livemode":false,"latest_charge":"ch_race","status":"succeeded"}`
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/account":
			_, _ = w.Write([]byte(`{"object":"account","id":"acct_Execution"}`))
		case "POST /v1/payment_intents":
			if r.Header.Get("Idempotency-Key") != "create:"+spec.PaymentID || r.FormValue("confirm") != "false" {
				t.Error("concurrent creation changed identity or requested confirmation")
			}
			if creates.Add(1) == 1 {
				close(firstCreating)
				select {
				case <-confirming:
				case <-release:
					return
				case <-r.Context().Done():
					t.Error("second executor did not confirm")
					return
				}
			}
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_race","amount":2500,"currency":"usd","amount_received":0,"livemode":false,"confirmation_method":"manual","capture_method":"automatic","status":"requires_payment_method"}`))
		case "POST /v1/payment_intents/pi_race/confirm":
			if posts.Add(1) != 1 {
				t.Error("confirmed twice")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			close(confirming)
			select {
			case <-observed:
			case <-release:
				return
			case <-r.Context().Done():
				t.Error("concurrent executor did not inquire")
				return
			}
			_, _ = w.Write([]byte(success))
		case "GET /v1/payment_intents/pi_race":
			if reads.Add(1) == 1 {
				close(observed)
				_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_race","amount":2500,"currency":"usd","livemode":false,"status":"requires_confirmation"}`))
				return
			}
			_, _ = w.Write([]byte(success))
		case "POST /v1/payment_intents/pi_action/confirm":
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_action","amount":2500,"currency":"usd","livemode":false,"status":"requires_action"}`))
		case "POST /v1/payment_intents/pi_late_failure/confirm", "POST /v1/payment_intents/pi_late_action/confirm":
			id := lateFailure
			if r.URL.Path == "/v1/payment_intents/pi_late_action/confirm" {
				id = lateAction
			}
			if err := postgres.Transact(r.Context(), worker, func(tx pgx.Tx) error {
				_, err := payworker.ApplyInquiryTx(r.Context(), tx, id, payworker.ChargeResult{
					Status: payworker.StatusSucceeded, ProviderName: "stripe", ProviderChargeID: "ch_late",
				}, recorder)
				return err
			}); err != nil {
				t.Error(err)
			}
			if id == lateFailure {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_late_action","amount":2500,"currency":"usd","livemode":false,"status":"requires_action"}`))
		default:
			t.Errorf("unauthorized %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	defer close(release)
	keyFile := filepath.Join(t.TempDir(), "write")
	check(t, os.WriteFile(keyFile, []byte("rk_test_write"), 0o600))
	cfg := stripepay.WorkerConfig{AccountID: stripeAccount, WriteKeyFile: keyFile}
	if _, err := assembleStripe(t, worker, cfg, stripepay.WorkerCommand(payworker.LocalSettlement(), transport)); err == nil {
		t.Fatal("events without publication allowed")
	}
	registry, err := assembleStripe(t, worker, cfg, stripepay.WorkerCommand(outcome.Settlement(), transport))
	check(t, err)
	done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, worker, registry) })
	select {
	case <-firstCreating:
		again()
	case <-done:
		t.Fatalf("worker stopped before creation: %v", wait())
	case <-time.After(15 * time.Second):
		t.Fatal("missing creation")
	}
	awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=6 AND bool_and(state IN ('completed','cancelled','discarded'))
        FROM app.river_job WHERE queue='stripe_payments' AND state<>'pending'`)
	var held bool
	check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.payment_facts)
        AND NOT EXISTS(SELECT FROM app.river_job WHERE queue='publish')
        AND (SELECT count(*)=3 AND bool_and(last_error_code='payment_review' AND status='uncertain' AND dispatch_count=0)
             FROM app.payments WHERE payment_id IN ($1,$2,$3))
        AND (SELECT stop_reason='expired' FROM app.stripe_dispatch WHERE payment_id=$1)
        AND (SELECT stop_reason='requires_action' FROM app.stripe_dispatch WHERE payment_id=$4)
        AND (SELECT dispatch_count=1 AND status='uncertain' FROM app.payments WHERE payment_id=$5)`,
		expired, aged, disputed, action.PaymentID, spec.PaymentID).Scan(&held))
	if !held || creates.Load() != 2 || posts.Load() != 1 || reads.Load() != 1 {
		t.Fatalf("lost hold or duplicate confirm: held=%v create=%d confirm=%d GET=%d", held, creates.Load(), posts.Load(), reads.Load())
	}
	exec("ALTER TABLE app.payment_facts DROP CONSTRAINT lost_local_commit")
	again()
	awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=1 AND bool_and(evidence_source='provider_inquiry')
        AND (SELECT count(*)=1 FROM app.river_job WHERE queue='publish') FROM app.payment_facts WHERE payment_id=$1`, spec.PaymentID)
	spec.AmountMinor = 999_999_999_999
	spec.PayBy = time.Now().Add(-time.Hour)
	unstarted := start()
	awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.payments p JOIN app.payment_facts f USING(payment_id)
		JOIN app.payment_publications b ON b.event_id=f.event_id
		JOIN app.river_job j ON j.id=p.river_job_id
		WHERE p.payment_id=$1 AND p.status='declined' AND p.dispatch_count=0 AND p.payment_token IS NULL
		AND f.evidence_source='pre_send_rejected' AND f.decline_code='expired_before_dispatch' AND j.state='completed' AND j.attempt=1
		AND NOT EXISTS (SELECT FROM app.stripe_intents WHERE payment_id=$1))`, unstarted)
	exec("UPDATE app.river_job SET state='available' WHERE args->>'payment_id' IN ($1,$2)", lateFailure, lateAction)
	awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=2 AND bool_and(j.finalized_at IS NOT NULL)
		FROM app.river_job j WHERE args->>'payment_id' IN ($1,$2)`, lateFailure, lateAction)
	var completed bool
	check(t, admin.QueryRow(ctx, `SELECT count(*)=2 AND bool_and(j.state='completed' AND f.outcome='succeeded')
		FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id JOIN app.payment_facts f USING(payment_id)
		WHERE p.payment_id IN ($1,$2)`, lateFailure, lateAction).Scan(&completed))
	if !completed {
		t.Error("late Stripe errors failed jobs after successful settlement")
	}
	exec("UPDATE app.payments SET pay_by=clock_timestamp()+interval '200 milliseconds' WHERE payment_id=$1", crossing)
	lock, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	_, err = lock.Exec(ctx, "LOCK TABLE app.stripe_dispatch IN SHARE MODE")
	check(t, err)
	check(t, postgres.Transact(ctx, worker, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE app.river_job SET state='available' WHERE args->>'payment_id'=$1", crossing)
		return err
	}))
	pgtest.AwaitSQL(t, admin, 4*time.Second, 10*time.Millisecond,
		"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid)))")
	pgtest.AwaitSQL(t, admin, 4*time.Second, 10*time.Millisecond,
		"SELECT pay_by<=clock_timestamp() FROM app.payments WHERE payment_id=$1", crossing)
	check(t, lock.Commit(ctx))
	awaitSQLOrDone(t, ctx, admin, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT j.state IN ('cancelled','completed')
		FROM app.river_job j WHERE j.args->>'payment_id'=$1`, crossing)
	var stopped bool
	check(t, admin.QueryRow(ctx, `SELECT p.last_error_code IS NOT DISTINCT FROM 'payment_review' AND d.stop_reason IS NOT DISTINCT FROM 'expired'
		AND d.confirm_authorized_at IS NULL FROM app.payments p JOIN app.stripe_dispatch d USING(payment_id) WHERE payment_id=$1`, crossing).Scan(&stopped))
	if !stopped {
		t.Fatal("confirmation crossing the deadline did not record expiry")
	}
	check(t, stop())
	if posts.Load() != 1 || reads.Load() != 2 {
		t.Fatalf("unexpected recovery POST=%d GET=%d", posts.Load(), reads.Load())
	}
}
