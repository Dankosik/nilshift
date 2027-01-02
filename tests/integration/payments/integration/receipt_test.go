//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/payments/payenqueue"
	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/payments/internal/app"
	"example.com/backend/tests/integration/payments/internal/svc"
)

func TestPaymentReceipt(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")
	opts := payments.LocalMigrations()
	opts.Config = cluster.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	admin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	paymentSvc, err := svc.New(openPool(t, "payments", cluster.Config("payments_app")))
	check(t, err)
	prepare, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	first, err := paymentSvc.Pool.Acquire(prepare)
	check(t, err)
	err = paymentSvc.Pool.Ping(prepare)
	first.Release()
	check(t, err)
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	key := uuid.New().String()
	req := svc.StartRequest{
		ReservationID: uuid.New().String(), OrderID: uuid.New().String(),
		AmountMinor: 1250, Currency: "USD", PaymentToken: "tok_private_canary",
	}
	var logs probe.SyncBuffer
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

	var attempts [2]struct {
		result  payenqueue.Accepted
		outcome idempotency.Outcome
	}
	check(t, postgrestest.ConcurrentWrites(ctx, admin, pgx.Identifier{"app", "request_receipt"}, len(attempts), func(ctx context.Context, i int) error {
		result, outcome, err := paymentSvc.StartPayment(ctx, actor, key, req)
		attempts[i].result, attempts[i].outcome = result, outcome
		return err
	}))
	a, b := attempts[0], attempts[1]
	if a.outcome == idempotency.OutcomeReplayedRace {
		a, b = b, a
	}
	if a.result != b.result || a.outcome != idempotency.OutcomeCreated || b.outcome != idempotency.OutcomeReplayedRace {
		t.Fatalf("concurrent payment outcomes = %q and %q, same result = %t", a.outcome, b.outcome, a.result == b.result)
	}
	var safe bool
	check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*)=1 FROM app.payments)
		AND (SELECT count(*)=1 AND bool_and(kind='payment_settle_v1' AND args->>'payment_id'=$1) FROM app.river_job)
		AND count(*)=1 AND bool_and(response->>'payment_id'=$1 AND strpos(to_jsonb(r)::text,$2)=0)
		FROM app.request_receipt r`, a.result.PaymentID, req.PaymentToken).Scan(&safe))
	if !safe {
		t.Fatal("expected one payment, its settlement job and one token-free receipt")
	}

	srv, err := app.Mount(service.LocalConfig{
		Profile: "local", ListenOn: freePort(t), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 16,
	}, paymentSvc, actor)
	check(t, err)
	api := httptest.NewServer(srv)
	defer api.Close()
	const replacement = "tok_replacement_canary"
	payload := map[string]any{
		"reservation_id": req.ReservationID, "order_id": req.OrderID,
		"amount_minor": req.AmountMinor, "currency": req.Currency,
		"payment_token": replacement, "pay_by_seconds": 30,
	}
	var deadline time.Time
	check(t, admin.QueryRow(ctx, "SELECT pay_by FROM app.payments").Scan(&deadline))
	status, body, location := postPayment(t, api.URL, key, payload)
	var accepted payenqueue.Accepted
	check(t, json.Unmarshal(body, &accepted))
	if status != http.StatusAccepted || location != "/v1/payments/"+a.result.PaymentID || accepted != a.result {
		t.Fatalf("replayed payment = %d %q %+v", status, location, accepted)
	}
	check(t, admin.QueryRow(ctx, "SELECT payment_token=$1 AND pay_by=$2 FROM app.payments", req.PaymentToken, deadline).Scan(&safe))
	if !safe {
		t.Fatal("replay changed the payment token or dispatch deadline")
	}
	for _, tc := range []struct {
		field  string
		value  any
		status int
	}{
		{"reservation_id", uuid.New().String(), 422},
		{"order_id", uuid.New().String(), 422},
		{"order_id", nil, 422},
		{"amount_minor", 1251, 422},
		{"currency", "EUR", 422},
		{"payment_token", nil, 400},
		{"payment_token", " ", 400},
		{"pay_by_seconds", 86401, 400},
	} {
		modified := maps.Clone(payload)
		if tc.value == nil {
			delete(modified, tc.field)
		} else {
			modified[tc.field] = tc.value
		}
		if status, _, location := postPayment(t, api.URL, key, modified); status != tc.status || location != "" {
			t.Fatalf("replay with %s=%v returned %d %q, want %d", tc.field, tc.value, status, location, tc.status)
		}
	}
	delete(payload, "order_id")
	if status, _, _ := postPayment(t, api.URL, uuid.New().String(), payload); status != http.StatusBadRequest {
		t.Fatalf("new payment without order returned %d", status)
	}

	legacy := req
	legacy.OrderID = ""
	_, err = admin.Exec(ctx, `UPDATE app.request_receipt SET response=response-'order_id', intent=intent-'order_id'`)
	check(t, err)
	got, outcome, err := paymentSvc.StartPayment(ctx, actor, key, legacy)
	check(t, err)
	want := a.result
	want.OrderID = ""
	if got != want || outcome != idempotency.OutcomeReplayed {
		t.Fatalf("legacy replay = %+v %q", got, outcome)
	}
	refuse := func(want error) {
		t.Helper()
		got, outcome, err := paymentSvc.StartPayment(ctx, actor, key, req)
		if !errors.Is(err, want) || got != (payenqueue.Accepted{}) || outcome != "" {
			t.Fatalf("replay = %+v %q %v, want only %v", got, outcome, err, want)
		}
	}
	refuse(idempotency.ErrMismatch)
	_, err = admin.Exec(ctx, `UPDATE app.request_receipt SET intent=jsonb_set(intent,'{amount_minor}','9999')`)
	check(t, err)
	refuse(idempotency.ErrUnresolved)
	_, err = admin.Exec(ctx, `UPDATE app.payments SET principal_id=gen_random_uuid()`)
	check(t, err)
	refuse(svc.ErrForbidden)
	_, err = admin.Exec(ctx, "UPDATE app.request_receipt SET response_version=2")
	check(t, err)
	refuse(idempotency.ErrUnresolved)
	_, err = admin.Exec(ctx, `UPDATE app.request_receipt SET response_version=1, intent='{}'`)
	check(t, err)
	refuse(svc.ErrForbidden)
	_, err = admin.Exec(ctx, `UPDATE app.payments SET principal_id=$1`, actor.PrincipalID)
	check(t, err)
	refuse(idempotency.ErrUnresolved)
	signals := logs.String()
	for _, private := range []string{key, req.PaymentToken, replacement} {
		if strings.Contains(signals, private) {
			t.Fatal("payment logs contain a raw key or token")
		}
	}
	if !strings.Contains(signals, `"op_ref":"`+actor.StartPaymentScope(key).Ref()+`"`) ||
		strings.Count(signals, `"op_outcome":"created"`) != 1 ||
		strings.Count(signals, `"op_outcome":"replayed_race"`) != 1 ||
		strings.Count(signals, `"op_outcome":"replayed"`) != 2 ||
		strings.Count(signals, `"op_outcome":"unknown"`) != 3 {
		t.Fatal("expected correlated payment outcomes exactly once per creation, replay and corrupt receipt")
	}

	t.Run("producer_authorization_hooks", func(t *testing.T) {
		db := svc.Writes().Operation(postgres.Observer{Pool: paymentSvc.Pool, Message: "payments hook test"})
		producer, err := payenqueue.NewProducer()
		check(t, err)
		errClosed := errors.New("reservation_closed")
		errDenied := errors.New("replay_denied")
		newStart := func(key string) payenqueue.Start {
			return payenqueue.Start{
				Scope:       actor.StartPaymentScope(key),
				Observation: command.Observation{LogMessage: "payment hook", Denied: []error{payenqueue.ErrForbidden, errDenied}},
				Intent: payenqueue.Intent{
					ReservationID: uuid.NewV7().String(),
					OrderID:       uuid.NewV7().String(),
					AmountMinor:   2100,
					Currency:      "EUR",
				},
			}
		}

		rejectedKey := uuid.NewV7().String()
		rejected := newStart(rejectedKey)
		rejected.AuthorizeTx = func(context.Context, pgx.Tx) (time.Time, error) { return time.Time{}, errClosed }
		rejected.AuthorizeReplay = func(context.Context, idempotency.RowQuerier, payenqueue.Intent) error { return nil }
		if got, out, err := producer.Accept(ctx, db, rejected, "tok_hook_closed"); !errors.Is(err, errClosed) || got != (payenqueue.Accepted{}) || out != "" {
			t.Fatalf("AuthorizeTx rejection = (%+v, %q, %v), want %v", got, out, err, errClosed)
		}
		var leaked bool
		check(t, admin.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.payments WHERE reservation_id=$1)
			OR EXISTS(SELECT FROM app.request_receipt WHERE idempotency_key=$2)`, rejected.Intent.ReservationID, rejectedKey).Scan(&leaked))
		if leaked {
			t.Fatal("AuthorizeTx error left payment or receipt committed")
		}

		zeroDeadlineKey := uuid.NewV7().String()
		zeroDeadline := newStart(zeroDeadlineKey)
		zeroDeadline.AuthorizeTx = func(context.Context, pgx.Tx) (time.Time, error) { return time.Time{}, nil }
		zeroDeadline.AuthorizeReplay = func(context.Context, idempotency.RowQuerier, payenqueue.Intent) error { return nil }
		if _, _, err := producer.Accept(ctx, db, zeroDeadline, "tok_hook_zero"); !errors.Is(err, payenqueue.ErrInvalid) {
			t.Fatalf("zero deadline = %v, want ErrInvalid", err)
		}

		hookKey := uuid.NewV7().String()
		hookStart := newStart(hookKey)
		wantDeadline := time.Now().UTC().Add(42 * time.Minute).Truncate(time.Microsecond)
		hookStart.AuthorizeTx = func(context.Context, pgx.Tx) (time.Time, error) { return wantDeadline, nil }
		hookStart.AuthorizeReplay = func(context.Context, idempotency.RowQuerier, payenqueue.Intent) error {
			t.Fatal("AuthorizeReplay ran on initial creation")
			return nil
		}
		created, out, err := producer.Accept(ctx, db, hookStart, "tok_hook_ok")
		check(t, err)
		if out != idempotency.OutcomeCreated {
			t.Fatalf("initial accept outcome = %q, want created", out)
		}
		var savedDeadline time.Time
		check(t, admin.QueryRow(ctx, "SELECT pay_by FROM app.payments WHERE payment_id=$1", created.PaymentID).Scan(&savedDeadline))
		if !savedDeadline.Equal(wantDeadline) {
			t.Fatalf("saved pay_by = %v, want %v", savedDeadline, wantDeadline)
		}

		var observedIntent payenqueue.Intent
		deniedReplay := hookStart
		deniedReplay.Intent.AmountMinor = 9999
		deniedReplay.AuthorizeTx = func(context.Context, pgx.Tx) (time.Time, error) {
			t.Fatal("AuthorizeTx ran on replay")
			return time.Time{}, nil
		}
		deniedReplay.AuthorizeReplay = func(_ context.Context, _ idempotency.RowQuerier, stored payenqueue.Intent) error {
			observedIntent = stored
			return errDenied
		}
		if got, out, err := producer.Accept(ctx, db, deniedReplay, "tok_hook_replay"); !errors.Is(err, errDenied) || got != (payenqueue.Accepted{}) || out != "" {
			t.Fatalf("denied mismatched replay = (%+v, %q, %v), want %v before mismatch", got, out, err, errDenied)
		}
		if observedIntent != hookStart.Intent {
			t.Fatalf("AuthorizeReplay received %+v, want %+v", observedIntent, hookStart.Intent)
		}

		allowedReplay := hookStart
		allowedReplay.AuthorizeTx = deniedReplay.AuthorizeTx
		allowedReplay.AuthorizeReplay = func(_ context.Context, _ idempotency.RowQuerier, stored payenqueue.Intent) error {
			if stored != hookStart.Intent {
				t.Fatalf("allowed replay received %+v, want %+v", stored, hookStart.Intent)
			}
			return nil
		}
		replayed, out, err := producer.Accept(ctx, db, allowedReplay, "tok_hook_other")
		check(t, err)
		if replayed != created || out != idempotency.OutcomeReplayed {
			t.Fatalf("allowed replay = (%+v, %q), want (%+v, replayed)", replayed, out, created)
		}
	})
}
