//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/payments"
	"example.com/backend/examples/payments/internal/stripepay"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
	"example.com/backend/tests/fixtures/pgtest"
)

func stripeTransport(t *testing.T, handler http.HandlerFunc) http.RoundTripper {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	base, ok := server.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatal("expected a TLS test transport")
	}
	transport := base.Clone()
	transport.TLSClientConfig.ServerName = "example.com"
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	t.Cleanup(transport.CloseIdleConnections)
	return transport
}

func TestStripeInquiry(t *testing.T) {
	ctx := t.Context()
	keyFile := filepath.Join(t.TempDir(), "key")
	check(t, os.WriteFile(keyFile, []byte("rk_test_fixture"), 0o600))
	var calls atomic.Int32
	transport := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Host != "api.stripe.com" ||
			r.Header.Get("Authorization") != "Bearer rk_test_fixture" {
			t.Error("unexpected Stripe request")
		}
		switch r.URL.RequestURI() {
		case "/v1/account":
			_, _ = w.Write([]byte(`{"object":"account","id":"acct_shop"}`))
		case "/v1/payment_intents/pi_order":
			calls.Add(1)
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_order","livemode":false,"currency":"usd",
				"amount":1200,"amount_received":1200,"status":"succeeded","latest_charge":"ch_authorized",
				"metadata":{"payment_id":"other","url":"https://other.invalid"}}`))
		default:
			t.Errorf("unexpected Stripe target: %s", r.URL.RequestURI())
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	source := stripehook.Source{AccountID: "acct_shop", Scope: "payments"}
	reader, err := stripepay.NewReader(ctx, source, keyFile, transport)
	check(t, err)
	binding := stripepay.Binding{PaymentID: uuid.NewV7().String(), AccountID: source.AccountID, IntentID: "pi_order", AmountMinor: 1200, Currency: "USD"}
	got, err := reader.Retrieve(ctx, binding)
	check(t, err)
	if got != (payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stripe", ProviderChargeID: "ch_authorized"}) || calls.Load() != 1 {
		t.Fatalf("got %+v after %d requests", got, calls.Load())
	}
	source.AccountID = "acct_other"
	if _, err := stripepay.NewReader(ctx, source, keyFile, transport); !errors.Is(err, stripepay.ErrAccount) {
		t.Fatalf("mismatched Stripe account returned %v", err)
	}
}

func TestStripeBinding(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")
	opts := payments.LocalMigrations()
	opts.Config = cluster.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	cfg := cluster.Config("payments_worker")
	cfg.LockTimeoutMillis, cfg.StatementTimeoutMillis, cfg.IdleInTxTimeoutMillis = 3000, 5000, 5000
	pool := openWorkerPool(t, "payments", cfg)
	source := stripehook.Source{AccountID: "acct_shop", Scope: "payments"}
	newPayment := func() string {
		t.Helper()
		id := uuid.NewV7().String()
		_, err := db.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, pay_by)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 1200, 'USD', now())`, id)
		check(t, err)
		return id
	}

	for _, name := range []string{"same_payment", "same_intent", "identical"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			payment, intent := newPayment(), "pi_"+name
			otherPayment, otherIntent := payment, intent
			var want error
			switch name {
			case "same_payment":
				otherIntent, want = "pi_replacement", stripepay.ErrBindingConflict
			case "same_intent":
				otherPayment, want = newPayment(), stripepay.ErrBindingConflict
			}
			tx, err := pool.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			check(t, stripepay.BindTx(ctx, tx, source, payment, intent))
			done, wait, _ := startBackground(t, ctx, func(ctx context.Context) error {
				return postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
					return stripepay.BindTx(ctx, tx, source, otherPayment, otherIntent)
				})
			})
			awaitSQLOrDone(t, ctx, db, done, wait, 3*time.Second, 5*time.Millisecond,
				`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)))`, tx.Conn().PgConn().PID())
			check(t, tx.Commit(ctx))
			if err := wait(); !errors.Is(err, want) {
				t.Fatalf("competing insert returned %v, want %v", err, want)
			}
			binding, err := stripepay.Lookup(ctx, db, source, intent)
			check(t, err)
			if binding.PaymentID != payment || binding.AmountMinor != 1200 || binding.Currency != "USD" {
				t.Fatalf("wrong local owner or terms: %+v", binding)
			}
			got, err := stripepay.ByPayment(ctx, pool, source, payment)
			check(t, err)
			if got != binding {
				t.Fatalf("reverse lookup returned %+v, want %+v", got, binding)
			}
		})
	}
}
