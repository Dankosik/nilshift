//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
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

func TestStripeBinding(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "paystripe", "app,worker,webhook")
	opts := payments.StripeLocalMigrations()
	opts.Config = cluster.Config("paystripe_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := connectAdmin(t, ctx, cluster.AdminDSN("paystripe"))
	_, err = db.Exec(ctx, "GRANT REFERENCES(account_id) ON app.stripe_profile TO paystripe_app")
	check(t, err)
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("extra profile privileges accepted: %v", err)
	}
	_, err = db.Exec(ctx, "REVOKE REFERENCES(account_id) ON app.stripe_profile FROM paystripe_app")
	check(t, err)
	_, err = db.Exec(ctx, "ALTER TABLE app.stripe_dispatch SET UNLOGGED")
	check(t, err)
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("unlogged Stripe dispatch accepted: %v", err)
	}
	_, err = db.Exec(ctx, "ALTER TABLE app.stripe_dispatch SET LOGGED; CREATE ROLE paystripe_operator; GRANT SELECT ON app.stripe_intents TO paystripe_operator")
	check(t, err)
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("operator read of Stripe intents accepted: %v", err)
	}
	_, err = db.Exec(ctx, "REVOKE SELECT ON app.stripe_intents FROM paystripe_operator")
	check(t, err)
	_, err = db.Exec(ctx, "GRANT INSERT ON app.stripe_dispatch TO paystripe_worker")
	check(t, err)
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("table-wide dispatch insert accepted: %v", err)
	}
	_, err = db.Exec(ctx, "REVOKE INSERT ON app.stripe_dispatch FROM paystripe_worker; GRANT INSERT (payment_id) ON app.stripe_dispatch TO paystripe_worker")
	check(t, err)
	cfg := cluster.Config("paystripe_worker")
	cfg.LockTimeoutMillis, cfg.StatementTimeoutMillis, cfg.IdleInTxTimeoutMillis = 3000, 5000, 5000
	pool := openWorkerPool(t, "paystripe", cfg)
	source := stripehook.Source{AccountID: "acct_shop", Scope: "payments"}
	_, err = db.Exec(ctx, "INSERT INTO app.stripe_profile(account_id) VALUES ($1)", source.AccountID)
	check(t, err)
	_, err = db.Exec(ctx, "GRANT UPDATE(intent_id) ON app.stripe_intents TO paystripe_worker")
	check(t, err)
	if n, err := migrate.Run(ctx, opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("mutable Stripe binding: applied=%d err=%v", n, err)
	}
	_, err = db.Exec(ctx, "REVOKE UPDATE(intent_id) ON app.stripe_intents FROM paystripe_worker")
	check(t, err)
	_, err = migrate.Run(ctx, opts)
	check(t, err)
	newPayment := func() string {
		t.Helper()
		id := uuid.NewV7().String()
		_, err := db.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, pay_by, stripe_account)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 1200, 'USD', now(), $2)`, id, source.AccountID)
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

	t.Run("scoped_identity", func(t *testing.T) {
		ctx := t.Context()
		id := newPayment()
		check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			return stripepay.BindTx(ctx, tx, source, id, "pi_shared")
		}))
		for _, owner := range []stripehook.Source{
			{AccountID: "acct_other", Scope: "payments"}, {AccountID: source.AccountID, Scope: "payments", LiveMode: true},
		} {
			if _, err := stripepay.Lookup(ctx, pool, owner, "pi_shared"); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("foreign intent in %s returned %v", owner.ID(), err)
			}
			if _, err := stripepay.ByPayment(ctx, pool, owner, id); !errors.Is(err, stripepay.ErrBindingConflict) {
				t.Fatalf("foreign payment in %s returned %v", owner.ID(), err)
			}
			other := newPayment()
			if err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
				return stripepay.BindTx(ctx, tx, owner, other, "pi_foreign")
			}); err == nil {
				t.Fatalf("foreign binding accepted for %s", owner.ID())
			}
		}
	})
}
