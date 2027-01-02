//go:build integration

package rental_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	sdk "github.com/stripe/stripe-go/v87"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/messaging/event"
	payment "example.com/backend/internal/platform/payments/payenqueue"
	schema "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/payments/stripe/stripenotice"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/payments/stripe/receiver"
	worker "example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/stripe"
)

func settlement() worker.SettlementPlan {
	b := event.Subject("rental.settled.v1")
	return worker.EventsSettlement(worker.Publication{Stream: "RENTALS", Encode: func(o worker.Outcome) (event.Message, error) {
		occurrence := event.Occurrence{Entity: o.ReservationID, Revision: 1, OccurredAt: o.DecidedAt}
		return b.EncodeProto(o.EventID, occurrence, &wrapperspb.StringValue{Value: string(o.Status)})
	}})
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type beforeNetwork struct {
	base     http.RoundTripper
	attempts atomic.Int32
}

func (b *beforeNetwork) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/confirm") {
		b.attempts.Add(1)
		_ = req.Body.Close()
		return nil, errors.New("stopped before confirm left process")
	}
	return b.base.RoundTrip(req)
}

func TestRental(t *testing.T) {
	t.Run("before_network", func(t *testing.T) { exercise(t, false) })
	t.Run("lost_reply", func(t *testing.T) { exercise(t, true) })
}

func exercise(t *testing.T, events bool) {
	ctx, finish := context.WithTimeout(t.Context(), 60*time.Second)
	defer finish()
	plan := schema.StripeLocalMigrations()
	var publish worker.SettlementPlan
	if events {
		plan = schema.StripeEventsMigrations()
		publish = settlement()
	}
	roleConfig := func(role string) postgres.Config {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("db", role+".json"))
		check(t, err)
		var cfg postgres.Config
		check(t, json.Unmarshal(raw, &cfg))
		return cfg
	}
	adminDSN, err := os.ReadFile(filepath.Join("db", "admin.dsn"))
	check(t, err)
	db, err := pgx.Connect(ctx, string(adminDSN))
	check(t, err)
	defer func() { check(t, db.Close(ctx)) }()
	if events {
		_, err = db.Exec(ctx, `DROP SCHEMA app, migrations CASCADE;
			CREATE SCHEMA app;
			CREATE SCHEMA migrations;
			REVOKE ALL ON SCHEMA app, migrations FROM PUBLIC;
			GRANT USAGE, CREATE ON SCHEMA app, migrations TO paystripe_migrator;
			GRANT USAGE ON SCHEMA app TO paystripe_app, paystripe_worker, paystripe_webhook`)
		check(t, err)
	}
	plan.Config = roleConfig("migrator")
	_, err = migrate.Run(ctx, plan)
	check(t, err)
	const account = "acct_rental"
	_, err = db.Exec(ctx, "INSERT INTO app.stripe_profile(account_id) VALUES($1)", account)
	check(t, err)
	_, err = db.Exec(ctx, `CREATE TABLE app.confirmed_rentals (
		reservation_id uuid PRIMARY KEY, event_id uuid UNIQUE NOT NULL REFERENCES app.payment_facts(event_id));
		GRANT INSERT ON app.confirmed_rentals TO paystripe_worker`)
	check(t, err)
	publish.AfterSettlementRecordedTx = func(ctx context.Context, tx pgx.Tx, o worker.Outcome) error {
		if o.Status != worker.StatusSucceeded {
			return errors.New("unexpected rental outcome")
		}
		_, err := tx.Exec(ctx, "INSERT INTO app.confirmed_rentals VALUES ($1,$2)", o.ReservationID, o.EventID)
		return err
	}
	app, err := postgres.NewPool(ctx, "paystripe", roleConfig("app"))
	check(t, err)
	defer app.Close()
	pool, err := postgres.NewWorkerPool(ctx, "paystripe", roleConfig("worker"))
	check(t, err)
	defer pool.Close()
	producer, err := payment.NewStripeProducer(account)
	check(t, err)
	check(t, producer.CheckAccess(ctx, app))
	order := payment.Spec{
		PaymentID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), ReservationID: uuid.NewV7().String(),
		TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(), AmountMinor: 1400, Currency: "EUR", PaymentToken: payment.StripeTestToken, PayBy: time.Now().Add(time.Hour),
	}
	check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
		_, err := producer.StartTx(ctx, tx, order)
		return err
	}))
	_, err = db.Exec(ctx, "UPDATE app.river_job SET max_attempts=1")
	check(t, err)
	var creates, confirms, reads atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "api.stripe.com" {
			t.Error("wrong SDK origin")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/account":
			_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_rental"}`)
		case "POST /v1/payment_intents":
			creates.Add(1)
			_, _ = fmt.Fprint(w, `{"object":"payment_intent","id":"pi_rent","livemode":false,"currency":"eur","amount":1400,"amount_received":0,"status":"requires_payment_method","capture_method":"automatic","confirmation_method":"manual"}`)
		case "POST /v1/payment_intents/pi_rent/confirm":
			confirms.Add(1)
			panic(http.ErrAbortHandler)
		case "GET /v1/payment_intents/pi_rent":
			reads.Add(1)
			if events {
				if r.Header.Get("Authorization") != "Bearer rk_test_reader" {
					t.Error("notice used a writer")
				}
				_, _ = fmt.Fprint(w, `{"object":"payment_intent","id":"pi_rent","livemode":false,"currency":"eur","amount":1400,"amount_received":1400,"latest_charge":"ch_rent","status":"succeeded"}`)
			} else {
				_, _ = fmt.Fprint(w, `{"object":"payment_intent","id":"pi_rent","livemode":false,"currency":"eur","amount":1400,"status":"requires_confirmation"}`)
			}
		default:
			t.Error("unexpected provider request")
		}
	}))
	server.StartTLS()
	raw, ok := server.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatal("missing TLS test transport")
	}
	base := raw.Clone()
	base.TLSClientConfig.ServerName = "example.com"
	base.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	defer base.CloseIdleConnections()
	key := func(value string) string {
		path := filepath.Join(t.TempDir(), "key")
		check(t, os.WriteFile(path, []byte(value), 0o600))
		return path
	}
	var transport http.RoundTripper = base
	barrier := &beforeNetwork{base: base}
	if !events {
		transport = barrier
	}
	execute, err := stripepay.WorkerCommand(publish, transport).Prepare(ctx, stripepay.WorkerConfig{AccountID: account, WriteKeyFile: key("rk_test_writer")}, nil)
	check(t, err)
	start := func(assemble jobs.Assemble) func() {
		run, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- (jobs.Runner{}).RunWithPool(run, pool, assemble) }()
		return func() { cancel(); check(t, <-done) }
	}
	defer start(execute)()
	wait := func(sql string) {
		t.Helper()
		waitCtx, stopWait := context.WithTimeout(ctx, 15*time.Second)
		defer stopWait()
		pending := errors.New("condition is still false")
		_, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			var ok bool
			if err := db.QueryRow(waitCtx, sql).Scan(&ok); err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			if !ok {
				return struct{}{}, pending
			}
			return struct{}{}, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		check(t, err)
	}
	wait(`SELECT EXISTS(SELECT FROM app.stripe_dispatch d JOIN app.payments p USING(payment_id)
		JOIN app.river_job j ON j.id=p.river_job_id WHERE d.confirm_authorized_at IS NOT NULL AND p.dispatch_count=1 AND p.status='uncertain' AND j.state='discarded')`)
	if !events {
		client, err := enqueue.NewInserter()
		check(t, err)
		check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
			_, err := client.InsertTx(ctx, tx, payment.StripeArgs{PaymentID: order.PaymentID}, &river.InsertOpts{Queue: payment.StripeQueue, MaxAttempts: 1})
			return err
		}))
		wait(`SELECT count(*)=2 AND bool_and(state='discarded') AND NOT EXISTS(TABLE app.payment_facts)
			AND EXISTS(SELECT FROM app.payments WHERE status='uncertain' AND dispatch_count=1) FROM app.river_job WHERE queue='stripe_payments'`)
		if barrier.attempts.Load() != 1 || confirms.Load() != 0 || reads.Load() != 1 || creates.Load() != 1 {
			t.Fatal("retried a possible charge")
		}
		return
	}
	const secret = "whsec_rental"
	v, err := receiver.Prepare(stripe.Config{Source: stripe.Source{AccountID: account}, SecretFiles: []string{key(secret)}})
	check(t, err)
	intake, err := postgres.NewWebhookPool(ctx, "paystripe", roleConfig("webhook"))
	check(t, err)
	defer intake.Close()
	h, err := receiver.Endpoint(ctx, intake, v, 4096, postgres.DefaultWriteBudget().CommitReserve)
	check(t, err)
	endpoint := httptest.NewTLSServer(http.TimeoutHandler(h, 3*time.Second, ""))
	defer endpoint.Close()
	const body = `{"id":"evt_rent","type":"v1.payment_intent.succeeded","object":"v2.core.event","livemode":false,"created":"2026-03-09T13:00:28Z","related_object":{"type":"payment_intent","id":"pi_rent"}}`
	for range 2 {
		requestCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpoint.URL+receiver.Path, strings.NewReader(body))
		check(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Stripe-Signature", sdk.GenerateTestSignedPayload(&sdk.UnsignedPayload{Payload: []byte(body), Secret: secret, Timestamp: time.Now()}).Header)
		res, err := endpoint.Client().Do(req)
		check(t, err)
		check(t, res.Body.Close())
		cancel()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("intake: %d", res.StatusCode)
		}
	}
	notices, err := stripenotice.Command(publish, base).Prepare(ctx, stripepay.ReconcileConfig{AccountID: account, ReadKeyFile: key("rk_test_reader")}, nil)
	check(t, err)
	defer start(notices)()
	wait(`SELECT count(*)=1 AND bool_and(f.outcome='succeeded' AND f.provider_charge_id='ch_rent' AND j.queue='publish')
		AND (SELECT count(*)=1 AND bool_and(state='completed') FROM app.webhook_events)
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='publish')
		FROM app.payment_facts f JOIN app.confirmed_rentals USING(event_id,reservation_id)
		JOIN app.payment_publications b USING(event_id) JOIN app.river_job j ON j.id=b.job_id`)
	if creates.Load() != 1 || confirms.Load() != 1 || reads.Load() != 1 {
		t.Fatal("lost reply duplicated payment or inquiry")
	}
}
