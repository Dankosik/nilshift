//go:build integration

package integration_test

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/payenqueue"
	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/receiver"
	"example.com/backend/internal/platform/payments/stripe/stripenotice"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/payments/stripe/striperelay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/inventory"
	inventoryevents "example.com/backend/tests/integration/inventory/events"
	"example.com/backend/tests/integration/inventory/events/subscriber"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func TestStripeRelease(t *testing.T) {
	t.Parallel()
	t.Run("direct_local", func(t *testing.T) {
		t.Parallel()
		exerciseStripeRelease(t, false)
	})
	t.Run("lost_confirmation_events", func(t *testing.T) {
		t.Parallel()
		exerciseStripeRelease(t, true)
	})
}

func exerciseStripeRelease(t *testing.T, events bool) {
	t.Helper()
	ctx := t.Context()
	var publish payworker.SettlementPlan
	plan := payments.StripeLocalMigrations()
	if events {
		publish = outcome.Settlement()
		plan = payments.StripeEventsMigrations()
	}
	f := stripeBeforeRecovery(t, events)
	plan.Config = f.cluster.Config("paystripe_migrator")
	remaining := 3
	diagnostics := pgtest.DiagnosticReader(t, f.db, "tests/diagnostics/sql/payments_saga.sql")
	spec := payenqueue.Spec{
		PaymentID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
		ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), AmountMinor: 1200, Currency: "USD",
		PaymentToken: payenqueue.StripeTestToken, PayBy: time.Now().Add(time.Hour),
	}
	client, err := enqueue.NewInserter()
	check(t, err)
	check(t, postgres.Transact(ctx, f.app, func(tx pgx.Tx) error {
		_, err := payenqueue.StartStripeTx(ctx, tx, client, spec, f.source.AccountID)
		return err
	}))
	if events {
		if striperelay.Runner(outcome.Publication()).CheckAccess(ctx, f.worker) == nil {
			t.Fatal("relay accepted a database without publication bindings")
		}
		applied, err := migrate.Run(ctx, plan)
		if err != nil || applied != 5 {
			t.Fatalf("events expansion applied %d migrations: %v", applied, err)
		}
		remaining = 0
		f.serveEndpoint(t)
	} else {
		v, err := receiver.Prepare(f.cfg.Stripe)
		check(t, err)
		h, err := ingest.New(ctx, f.app, f.cfg.MaxBytes, postgres.DefaultWriteBudget().CommitReserve, func(header http.Header, body []byte) ingest.Notice[stripe.Notice] {
			n, err := v.Verify(header, body)
			if err != nil {
				return ingest.Notice[stripe.Notice]{}
			}
			return ingest.Notice[stripe.Notice]{SourceID: n.Source.ID(), EventID: n.EventID, Type: n.Type, OccurredAt: n.Created, Version: n.Version, Projection: n, Status: ingest.Supported}
		}, stripe.Notice.Equivalent)
		check(t, err)
		tls, err := web.PrepareTLS(f.cfg.TLS)
		check(t, err)
		mux := http.NewServeMux()
		mux.Handle("POST "+receiver.Path, h)
		srv, err := web.New(f.cfg.Server, mux, tls, web.WithoutProbes())
		check(t, err)
		f.server = httptest.NewTLSServer(srv)
		t.Cleanup(f.server.Close)
	}
	var creates, confirms atomic.Int32
	transport := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/account":
			_, _ = w.Write([]byte(`{"object":"account","id":"acct_shop"}`))
		case "POST /v1/payment_intents":
			creates.Add(1)
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_order","livemode":false,"currency":"usd","amount":1200,
				"amount_received":0,"status":"requires_payment_method","capture_method":"automatic","confirmation_method":"manual"}`))
		case "POST /v1/payment_intents/pi_order/confirm":
			confirms.Add(1)
			if events {
				panic(http.ErrAbortHandler)
			}
			stripeReply(w, "succeeded", "ch_release")
		default:
			t.Errorf("unexpected outgoing request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	key := filepath.Join(t.TempDir(), "executor")
	check(t, os.WriteFile(key, []byte("rk_test_executor"), 0o600))
	cfg := stripepay.WorkerConfig{AccountID: f.source.AccountID, WriteKeyFile: key}
	executor, err := assembleStripe(t, f.worker, cfg, stripepay.WorkerCommand(publish, transport))
	check(t, err)
	if events {
		_, err = f.db.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE queue='stripe_payments'")
		check(t, err)
	}
	done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, executor) })
	want, evidence, decision := "completed", "provider_direct", "already_applied"
	publications := 0
	if events {
		want, evidence, decision = "discarded", "provider_inquiry", "applied"
		publications = 1
	}
	awaitSQLOrDone(t, ctx, f.db, done, wait, 20*time.Second, 25*time.Millisecond,
		"SELECT state::text=$1 FROM app.river_job WHERE queue='stripe_payments'", want)
	check(t, stop())
	var visible bool
	check(t, diagnostics.QueryRow(ctx, `SELECT payment_job_id IS NOT NULL AND payment_job_state IS NOT DISTINCT FROM $2
		AND payment_job_attempt=1 FROM diagnostics.payments_saga WHERE payment_id=$1`, spec.PaymentID, want).Scan(&visible))
	if !visible {
		t.Fatal("the operator cannot locate the Stripe execution attempt")
	}
	body := stripeBody("evt_release", "succeeded", "pi_order")
	f.post(t, body)
	f.server.Close()
	for _, want := range []int{remaining, 0} {
		applied, err := migrate.Run(ctx, plan)
		check(t, err)
		if applied != want {
			t.Fatalf("recovery upgrade applied %d migrations, want %d", applied, want)
		}
	}
	f.rejectIncompatible(t)
	f.finishBacklog(t, publish, decision)
	f.serveEndpoint(t)
	f.post(t, body)
	var eventID string
	var correct bool
	check(t, f.db.QueryRow(ctx, `SELECT fact.event_id,
		fact.provider_charge_id='ch_release' AND fact.evidence_source=$2 AND p.status='succeeded'
		AND i.intent_id='pi_order' AND i.account_id=p.stripe_account AND e.reference=fact.event_id::text
		AND (SELECT count(*)=1 FROM app.webhook_events)
		AND (SELECT count(*)=1 FROM app.river_job WHERE kind='webhook_v1')
		AND (SELECT count(*) FROM app.river_job WHERE queue='publish')=$3
		FROM app.payment_facts fact JOIN app.payments p USING(payment_id)
		JOIN app.stripe_intents i USING(payment_id) CROSS JOIN app.webhook_events e
		WHERE p.payment_id=$1`, spec.PaymentID, evidence, publications).Scan(&eventID, &correct))
	if !correct || creates.Load() != 1 || confirms.Load() != 1 {
		t.Fatalf("durable proof=%v, creates=%d confirms=%d", correct, creates.Load(), confirms.Load())
	}
	if events {
		f.verifyInventory(t, spec, eventID)
	}
}

func stripeBeforeRecovery(t *testing.T, events bool) *webhookFlow {
	t.Helper()
	plan := payments.StripeLocalMigrations()
	base, err := fs.ReadFile(plan.Base.FS, "migrations/00001_river.sql")
	check(t, err)
	plan.Base.FS = fstest.MapFS{"00001_river.sql": {Data: base}}
	plan.River.Privileges = migrate.Check{
		Name: "legacy.cleanup", Requires: "worker",
		SQL: "SELECT has_table_privilege('paystripe_worker','app.river_job','DELETE')",
	}
	const file = "00010_webhooks.sql"
	last := len(plan.Extra) - 1
	initial, err := fs.ReadFile(plan.Extra[last].FS, file)
	check(t, err)
	plan.Extra = append(plan.Extra[:last:last], migrate.Input{
		FS: fstest.MapFS{file: &fstest.MapFile{Data: initial}}, VerifySQL: schema.VerifySQL,
	})
	if events {
		const mode = "00005_events.sql"
		data, err := fs.ReadFile(payments.StripeEventsMigrations().Extra[0].FS, mode)
		check(t, err)
		plan.Extra[0] = migrate.Input{FS: fstest.MapFS{mode: &fstest.MapFile{Data: data}}}
	}
	return stripeWebhookWithPlan(t, plan)
}

func (f *webhookFlow) rejectIncompatible(t *testing.T) {
	t.Helper()
	r := jobs.NewRegistry()
	jobs.Declare[payenqueue.StripeArgs](r)
	jobs.RegisterWorker(r, 1, river.WorkFunc(func(context.Context, *river.Job[payenqueue.ReconcileArgs]) error {
		t.Error("incompatible reader was admitted")
		return nil
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := jobs.Run(ctx, f.worker, r); !errors.Is(err, jobs.ErrUnknownKind) {
		t.Fatalf("incompatible reader returned %v", err)
	}
}

func (f *webhookFlow) finishBacklog(t *testing.T, publish payworker.SettlementPlan, decision string) {
	t.Helper()
	ctx := t.Context()
	transport := inquiryTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/payment_intents/pi_order" {
			t.Errorf("unexpected inquiry %s", r.URL.Path)
		}
		stripeReply(w, "succeeded", "ch_release")
	})
	cfg := stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}
	reader, err := assembleStripe(t, f.worker, cfg, stripenotice.Command(publish, transport))
	check(t, err)
	done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, reader) })
	awaitSQLOrDone(t, ctx, f.db, done, wait, 20*time.Second, 25*time.Millisecond,
		`SELECT e.state='completed' AND e.outcome=$1 AND j.state='completed' AND j.kind=$2
		FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id`, decision, ingest.Kind)
	check(t, stop())
}

func (f *webhookFlow) verifyInventory(t *testing.T, spec payenqueue.Spec, eventID string) {
	t.Helper()
	ctx := t.Context()
	f.cluster.Prepare(t, "inventory", "app,worker")
	_, err := migrate.Run(ctx, migrate.Options{
		Owner: "inventory", Roles: []string{"app", "worker"}, Base: inventory.Migrations(),
		Extra:  []migrate.Input{{FS: inventoryevents.MigrationsFS, VerifySQL: inventoryevents.VerifySQL}},
		Config: f.cluster.Config("inventory_migrator"),
	})
	check(t, err)
	db := connectAdmin(t, ctx, f.cluster.AdminDSN("inventory"))
	_, err = db.Exec(ctx, "INSERT INTO app.stock_item (tenant_id,sku,available) VALUES ($1,'last',0)", spec.TenantID)
	check(t, err)
	_, err = db.Exec(ctx, `INSERT INTO app.stock_reservation
		(tenant_id,reservation_id,order_id,principal_id,request_key,sku,quantity)
		VALUES ($1,$2,$3,$4,$5,'last',1)`, spec.TenantID, spec.ReservationID, spec.OrderID, spec.PrincipalID, uuid.NewV7())
	check(t, err)
	brk := broker.StartPayments(t)
	done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return striperelay.Runner(outcome.Publication()).Command("").Run(ctx, relay.Config{
			Postgres: f.cluster.Config("paystripe_worker"), JetStream: brk.Config(broker.Publisher),
		})
	})
	awaitSQLOrDone(t, ctx, f.db, done, wait, 20*time.Second, 25*time.Millisecond,
		`SELECT state='completed' AND metadata->'publication'->>'stream'='PAYMENTS'
		FROM app.river_job WHERE queue='publish' AND args->>'event_id'=$1`, eventID)
	check(t, stop())
	sub := runner.Subscriber[runner.Config]{
		Owner: "inventory", ServiceName: "inventory-subscriber",
		Stream: subscriber.Stream, Subject: string(subscriber.PaymentOutcome),
		CheckAccess: subscriber.CheckStockAccess,
		Apply: func(_ context.Context, _ *pgxpool.Pool, cfg runner.Config, _ *proc.Scope) (inbox.Handler, error) {
			return subscriber.NewConsumerApply(cfg.LogicalConsumer)
		},
	}
	admin, err := jetstream.Open(ctx, brk.Config(broker.Provisioner))
	check(t, err)
	defer admin.Conn.Close()
	consumer, err := admin.JS.Consumer(ctx, subscriber.Stream, subscriber.DefaultDurable)
	check(t, err)
	for pass := range 2 {
		if pass == 1 {
			info, err := consumer.Info(ctx)
			check(t, err)
			check(t, admin.JS.DeleteConsumer(ctx, subscriber.Stream, subscriber.DefaultDurable))
			consumer, err = admin.JS.CreateConsumer(ctx, subscriber.Stream, info.Config)
			check(t, err)
		}
		done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error {
			return sub.Run(ctx, runner.Config{
				Postgres: f.cluster.Config("inventory_worker"), JetStream: brk.Config(broker.Subscriber),
				LogicalConsumer: subscriber.LogicalConsumer, Durable: subscriber.DefaultDurable, Generation: "g1",
			})
		})
		_, err = backoff.Retry(ctx, func() (bool, error) {
			select {
			case <-done:
				return false, backoff.Permanent(errors.Join(errors.New("inventory stopped before acknowledgement"), wait()))
			default:
			}
			info, err := consumer.Info(ctx)
			if err != nil {
				return false, backoff.Permanent(err)
			}
			if info.AckFloor.Stream != 1 || info.NumAckPending != 0 {
				return false, errors.New("waiting for inventory acknowledgement")
			}
			return true, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(20*time.Second))
		check(t, err)
		check(t, stop())
		var ok bool
		check(t, db.QueryRow(ctx, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND NOT EXISTS (TABLE app.inbox_quarantine)
			AND (SELECT count(*)=1 AND bool_and(outcome='confirmed') FROM app.stock_reservation_decision
				WHERE tenant_id=$2 AND reservation_id=$3)`, eventID, spec.TenantID, spec.ReservationID).Scan(&ok))
		if !ok {
			t.Fatalf("inventory did not preserve the original decision on pass %d", pass)
		}
	}
}
