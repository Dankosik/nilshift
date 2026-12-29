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
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	payments "example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/stripepay"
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
	type reply struct {
		code int
		body string
	}
	replies := make(chan reply, 1)
	transport := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Host != "api.stripe.com" ||
			r.Header.Get("Authorization") != "Bearer rk_test_fixture" {
			t.Error("unexpected Stripe request")
		}
		switch r.URL.RequestURI() {
		case "/v1/account":
			_, _ = w.Write([]byte(`{"object":"account","id":"acct_shop"}`))
		case "/v1/payment_intents/pi_order":
			select {
			case result := <-replies:
				if result.code == 0 {
					_, _ = w.Write([]byte(result.body))
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Error(err)
					}
					<-r.Context().Done()
					return
				}
				if result.code == -1 {
					w.Header().Set("Content-Length", "65536")
					_, _ = w.Write([]byte(result.body))
					return
				}
				if result.code == http.StatusFound {
					w.Header().Set("Location", "/v1/payment_intents/pi_other")
				}
				w.WriteHeader(result.code)
				_, _ = w.Write([]byte(result.body))
			default:
				t.Error("unexpected Stripe inquiry or automatic retry")
				w.WriteHeader(http.StatusBadRequest)
			}
		default:
			t.Errorf("unexpected Stripe target: %s", r.URL.RequestURI())
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	source := stripehook.Source{AccountID: "acct_shop", Scope: "payments"}
	reader, err := stripepay.NewReader(ctx, source, keyFile, transport)
	check(t, err)
	binding := stripepay.Binding{PaymentID: uuid.NewV7().String(), AccountID: source.AccountID, IntentID: "pi_order", AmountMinor: 1200, Currency: "USD"}
	const success = `{"object":"payment_intent","id":"pi_order","livemode":false,"currency":"usd",
		"amount":1200,"amount_received":1200,"status":"succeeded","latest_charge":"ch_authorized",
		"metadata":{"payment_id":"other","url":"https://other.invalid"}}`
	replace := func(from, to string) string { return strings.Replace(success, from, to, 1) }
	paid := payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stripe", ProviderChargeID: "ch_authorized"}
	processing := payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stripe", ProviderChargeID: "ch_authorized"}
	insufficient := payworker.ChargeResult{Status: payworker.StatusInsufficient}
	conflict := payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"}
	for _, tc := range []struct {
		name     string
		response reply
		want     payworker.ChargeResult
		err      error
	}{
		{"paid", reply{200, success}, paid, nil},
		{"processing", reply{200, replace(`"amount_received":1200,"status":"succeeded"`, `"amount_received":0,"status":"processing"`)}, processing, nil},
		{"missing_charge", reply{200, replace(`"ch_authorized"`, "null")}, insufficient, nil},
		{"intent_as_charge", reply{200, replace("ch_authorized", "pi_order")}, insufficient, nil},
		{"missing_mode", reply{200, replace(`"livemode":false,`, "")}, insufficient, nil},
		{"missing_amount_received", reply{200, replace(`"amount_received":1200,`, "")}, insufficient, nil},
		{"missing_intent", reply{200, "{}"}, insufficient, nil},
		{"null", reply{200, "null"}, insufficient, nil},
		{"ambiguous_mode", reply{200, replace(`"livemode":false`, `"livemode":true,"livemode":false`)}, insufficient, nil},
		{"wrong_object", reply{200, replace("payment_intent", "charge")}, conflict, nil},
		{"wrong_id", reply{200, replace("pi_order", "pi_other")}, conflict, nil},
		{"wrong_mode", reply{200, replace("false", "true")}, conflict, nil},
		{"wrong_currency", reply{200, replace("usd", "eur")}, conflict, nil},
		{"wrong_amount", reply{200, replace(`"amount":1200`, `"amount":1000`)}, conflict, nil},
		{"partial", reply{200, replace(`"amount_received":1200`, `"amount_received":1100`)}, conflict, nil},
		{"failed_attempt", reply{200, replace("succeeded", "requires_payment_method")}, insufficient, nil},
		{"confirmation", reply{200, replace("succeeded", "requires_confirmation")}, insufficient, nil},
		{"action", reply{200, replace("succeeded", "requires_action")}, insufficient, nil},
		{"accepted", reply{202, success}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
		{"redirect", reply{302, success}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
		{"missing", reply{404, `{"error":{"message":"private_provider_details"}}`}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
		{"unavailable", reply{503, `{"error":{"message":"private_provider_details"}}`}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
		{"empty", reply{200, ""}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
		{"malformed", reply{200, "{"}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
		{"timeout", reply{0, success}, payworker.ChargeResult{}, context.DeadlineExceeded},
		{"interrupted", reply{-1, success}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
		{"limit", reply{200, success + strings.Repeat(" ", (1<<20)-len(success))}, paid, nil},
		{"overflow", reply{200, success + strings.Repeat(" ", (1<<20)+1-len(success))}, payworker.ChargeResult{}, stripeclient.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			replies <- tc.response
			got, err := reader.Retrieve(ctx, binding)
			select {
			case <-replies:
				t.Fatal("expected a single PaymentIntent request")
			default:
			}
			if got != tc.want || !errors.Is(err, tc.err) || (err != nil && strings.Contains(err.Error(), "private_provider_details")) {
				t.Fatalf("got %+v, %v, want %+v, %v", got, err, tc.want, tc.err)
			}
		})
	}
	foreign := binding
	foreign.AccountID = "acct_other"
	live := binding
	live.LiveMode = true
	path := binding
	path.IntentID = "pi_order/confirm"
	for _, invalid := range []stripepay.Binding{{}, foreign, live, path} {
		if got, err := reader.Retrieve(ctx, invalid); !errors.Is(err, stripepay.ErrBindingConflict) || got != (payworker.ChargeResult{}) {
			t.Fatalf("unsafe binding returned %+v, %v", got, err)
		}
	}
	source.AccountID = "acct_other"
	if _, err := stripepay.NewReader(ctx, source, keyFile, transport); !errors.Is(err, stripeclient.ErrAccount) {
		t.Fatalf("mismatched Stripe account returned %v", err)
	}
	for _, key := range []string{"rk_live_fixture", "sk_test_fixture", "rk_test_"} {
		check(t, os.WriteFile(keyFile, []byte(key), 0o600))
		if _, err := stripepay.NewReader(ctx, source, keyFile, transport); !errors.Is(err, stripehook.ErrConfig) {
			t.Fatalf("unsafe Stripe key returned %v", err)
		}
	}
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
