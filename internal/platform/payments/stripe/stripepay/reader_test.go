package stripepay_test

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
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripeclient"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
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
	if err := os.WriteFile(keyFile, []byte("rk_test_fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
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
					panic(http.ErrAbortHandler)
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
	if err != nil {
		t.Fatal(err)
	}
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
		{"missing_object", reply{200, replace(`"object":"payment_intent",`, "")}, insufficient, nil},
		{"missing_id", reply{200, replace(`"id":"pi_order",`, "")}, insufficient, nil},
		{"missing_mode", reply{200, replace(`"livemode":false,`, "")}, insufficient, nil},
		{"missing_amount", reply{200, replace(`"amount":1200,`, "")}, insufficient, nil},
		{"missing_currency", reply{200, replace(`"currency":"usd",`, "")}, insufficient, nil},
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
			budget := time.Second
			if tc.name == "timeout" {
				budget = 25 * time.Millisecond
			}
			callCtx, cancel := context.WithTimeout(t.Context(), budget)
			defer cancel()
			replies <- tc.response
			got, err := reader.Retrieve(callCtx, binding)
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
	zeroAmount := binding
	zeroAmount.AmountMinor = 0
	badPayment := binding
	badPayment.PaymentID = "not-a-uuid"
	emptyCurrency := binding
	emptyCurrency.Currency = ""
	for _, invalid := range []stripepay.Binding{{}, foreign, live, path, zeroAmount, badPayment, emptyCurrency} {
		if got, err := reader.Retrieve(ctx, invalid); !errors.Is(err, stripepay.ErrBindingConflict) || got != (payworker.ChargeResult{}) {
			t.Fatalf("unsafe binding returned %+v, %v", got, err)
		}
	}
	source.AccountID = "acct_other"
	if _, err := stripepay.NewReader(ctx, source, keyFile, transport); !errors.Is(err, stripeclient.ErrAccount) {
		t.Fatalf("mismatched Stripe account returned %v", err)
	}
	for _, key := range []string{"rk_live_fixture", "sk_test_fixture", "rk_test_"} {
		if err := os.WriteFile(keyFile, []byte(key), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := stripepay.NewReader(ctx, source, keyFile, transport); !errors.Is(err, stripehook.ErrConfig) {
			t.Fatalf("unsafe Stripe key returned %v", err)
		}
	}
}

func TestZeroReaderFailsClosed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	binding := stripepay.Binding{
		PaymentID:   uuid.NewV7().String(),
		AccountID:   "acct_shop",
		IntentID:    "pi_order",
		AmountMinor: 1200,
		Currency:    "USD",
	}
	for _, tc := range []struct {
		name   string
		reader *stripepay.Reader
	}{
		{"nil_reader", nil},
		{"zero_reader", &stripepay.Reader{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.reader.AccountID(); got != "" {
				t.Errorf("AccountID() = %q, want empty", got)
			}
			tc.reader.CloseIdleConnections()
			if got, err := tc.reader.Retrieve(ctx, binding); !errors.Is(err, stripepay.ErrBindingConflict) || got != (payworker.ChargeResult{}) {
				t.Errorf("Retrieve() = %+v, %v, want ErrBindingConflict", got, err)
			}
		})
	}
}

type forbidQueryTx struct {
	pgx.Tx
	t *testing.T
}

func (f forbidQueryTx) QueryRow(context.Context, string, ...any) pgx.Row {
	f.t.Fatal("unexpected database query for invalid binding")
	return nil
}

func (f forbidQueryTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	f.t.Fatal("unexpected database exec for invalid binding")
	return pgconn.CommandTag{}, nil
}

func TestBindingFailsClosedWithoutDatabase(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source := stripehook.Source{AccountID: "acct_shop", Scope: "payments"}
	valid := stripepay.Binding{
		PaymentID:   uuid.NewV7().String(),
		AccountID:   source.AccountID,
		IntentID:    "pi_order",
		AmountMinor: 1200,
		Currency:    "USD",
	}

	if err := valid.LockAndCheckTx(ctx, nil); !errors.Is(err, stripepay.ErrBindingConflict) {
		t.Errorf("LockAndCheckTx(nil tx) = %v, want ErrBindingConflict", err)
	}
	for _, tc := range []struct {
		name    string
		binding stripepay.Binding
	}{
		{"zero", stripepay.Binding{}},
		{"live_mode", stripepay.Binding{PaymentID: valid.PaymentID, AccountID: source.AccountID, LiveMode: true, IntentID: "pi_order", AmountMinor: 1200, Currency: "USD"}},
		{"invalid_account", stripepay.Binding{PaymentID: valid.PaymentID, AccountID: "shop", IntentID: "pi_order", AmountMinor: 1200, Currency: "USD"}},
		{"invalid_payment_id", stripepay.Binding{PaymentID: "bad", AccountID: source.AccountID, IntentID: "pi_order", AmountMinor: 1200, Currency: "USD"}},
		{"invalid_intent_id", stripepay.Binding{PaymentID: valid.PaymentID, AccountID: source.AccountID, IntentID: "ch_order", AmountMinor: 1200, Currency: "USD"}},
		{"zero_amount", stripepay.Binding{PaymentID: valid.PaymentID, AccountID: source.AccountID, IntentID: "pi_order", AmountMinor: 0, Currency: "USD"}},
		{"empty_currency", stripepay.Binding{PaymentID: valid.PaymentID, AccountID: source.AccountID, IntentID: "pi_order", AmountMinor: 1200, Currency: ""}},
	} {
		t.Run("lock_and_check/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if err := tc.binding.LockAndCheckTx(ctx, forbidQueryTx{t: t}); !errors.Is(err, stripepay.ErrBindingConflict) {
				t.Errorf("LockAndCheckTx() = %v, want ErrBindingConflict", err)
			}
		})
	}

	if err := stripepay.BindTx(ctx, nil, source, valid.PaymentID, valid.IntentID); !errors.Is(err, stripepay.ErrBindingConflict) {
		t.Errorf("BindTx(nil tx) = %v, want ErrBindingConflict", err)
	}
	if err := stripepay.BindTx(ctx, forbidQueryTx{t: t}, source, "not-a-uuid", valid.IntentID); !errors.Is(err, stripepay.ErrBindingConflict) {
		t.Errorf("BindTx(invalid paymentID) = %v, want ErrBindingConflict", err)
	}
	if _, err := stripepay.Lookup(ctx, nil, source, valid.IntentID); !errors.Is(err, stripepay.ErrBindingConflict) {
		t.Errorf("Lookup(nil db) = %v, want ErrBindingConflict", err)
	}
	if _, err := stripepay.ByPayment(ctx, nil, source, valid.PaymentID); !errors.Is(err, stripepay.ErrBindingConflict) {
		t.Errorf("ByPayment(nil db) = %v, want ErrBindingConflict", err)
	}
}
