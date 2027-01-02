package stripeclient_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"uuid"

	"example.com/backend/internal/platform/payments/stripe/stripeclient"
	"example.com/backend/internal/platform/webhook/stripe"
)

func testTransport(t *testing.T, handler http.HandlerFunc) *http.Transport {
	t.Helper()
	server := httptest.NewTestServer(t, handler)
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
	t.Cleanup(base.CloseIdleConnections)
	return base
}

func writerKey(t *testing.T) stripeclient.Key {
	t.Helper()
	source := stripe.Source{AccountID: "acct_shop"}
	file := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(file, []byte("rk_test_writer"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := stripeclient.LoadWriteKey(source, file)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

const created = `{"object":"payment_intent","id":"pi_order","amount":100,"currency":"usd","capture_method":"automatic","confirmation_method":"manual","livemode":false,"amount_received":0,"status":"requires_payment_method"}`

func TestStripeCreateEvidence(t *testing.T) {
	key := writerKey(t)
	for _, tc := range []struct {
		name, from, to, wantID string
		wantErr                error
	}{
		{"verified", "", "", "pi_order", nil},
		{"missing_mode", `"livemode":false,`, "", "", stripeclient.ErrUnavailable},
		{"missing_received", `"amount_received":0,`, "", "", stripeclient.ErrUnavailable},
		{"invalid_id", "pi_order", "ch_order", "", stripeclient.ErrUnavailable},
		{"duplicate_id", `"pi_order"`, `"pi_other","id":"pi_order"`, "", stripeclient.ErrUnavailable},
		{"missing_mode_before_conflict", `"livemode":false,"amount_received":0`, `"amount_received":100`, "", stripeclient.ErrUnavailable},
		{"live", "false", "true", "", stripeclient.ErrCreateConflict},
		{"received", `"amount_received":0`, `"amount_received":100`, "", stripeclient.ErrCreateConflict},
		{"object", "payment_intent", "charge", "", stripeclient.ErrCreateConflict},
		{"amount", "100", "99", "", stripeclient.ErrCreateConflict},
		{"currency", "usd", "eur", "", stripeclient.ErrCreateConflict},
		{"confirmation", "manual", "automatic", "", stripeclient.ErrCreateConflict},
		{"status", "requires_payment_method", "requires_confirmation", "", stripeclient.ErrCreateConflict},
		{"charge", "}", `,"latest_charge":"ch_order"}`, "", stripeclient.ErrCreateConflict},
		{"method", "}", `,"payment_method":"pm_card_visa"}`, "", stripeclient.ErrCreateConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := testTransport(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/account" {
					_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
					return
				}
				_, _ = fmt.Fprint(w, strings.Replace(created, tc.from, tc.to, 1))
			})
			client, err := key.Open(t.Context(), "acct_shop", transport)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(client.CloseIdleConnections)
			got, err := client.Create(t.Context(), uuid.NewV7().String(), 100, "USD")
			if got != tc.wantID || !errors.Is(err, tc.wantErr) {
				t.Fatalf("Create returned %q, %v, want %q, %v", got, err, tc.wantID, tc.wantErr)
			}
		})
	}
}

func TestStripeWriteResponses(t *testing.T) {
	key := writerKey(t)
	for _, tc := range []struct {
		name   string
		status int
		retry  bool
		want   error
	}{
		{"accepted_without_result", http.StatusAccepted, false, stripeclient.ErrUnavailable},
		{"redirect", http.StatusFound, false, stripeclient.ErrUnavailable},
		{"authentication", http.StatusUnauthorized, false, stripeclient.ErrAccess},
		{"permission", http.StatusForbidden, false, stripeclient.ErrAccess},
		{"invalid", http.StatusBadRequest, false, stripeclient.ErrInvalidRequest},
		{"retryable", http.StatusBadRequest, true, stripeclient.ErrUnavailable},
		{"rate_limit", http.StatusTooManyRequests, false, stripeclient.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := testTransport(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/account" {
					_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
					return
				}
				if tc.status == http.StatusFound {
					w.Header().Set("Location", "/other")
				}
				if tc.retry {
					w.Header().Set("Stripe-Should-Retry", "true")
				}
				w.WriteHeader(tc.status)
				if tc.status == http.StatusAccepted {
					_, _ = fmt.Fprint(w, created)
					return
				}
				_, _ = fmt.Fprint(w, `{"error":{"type":"invalid_request_error","message":"private_provider_details"}}`)
			})
			client, err := key.Open(t.Context(), "acct_shop", transport)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(client.CloseIdleConnections)
			id := uuid.NewV7().String()
			if intentID, err := client.Create(t.Context(), id, 100, "USD"); intentID != "" || !errors.Is(err, tc.want) || strings.Contains(err.Error(), "private_provider_details") {
				t.Errorf("unexpected create result for %s", tc.name)
			}
			if intent, err := client.Confirm(t.Context(), id, "pi_order"); intent != nil || !errors.Is(err, tc.want) || strings.Contains(err.Error(), "private_provider_details") {
				t.Errorf("unexpected confirm result for %s", tc.name)
			}
		})
	}
}

func TestScopedTestKeys(t *testing.T) {
	ctx := t.Context()
	id := uuid.NewV7().String()
	otherID := uuid.NewV7().String()
	var calls atomic.Int32
	base := testTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "api.stripe.com" || r.TLS == nil {
			t.Error("unexpected SDK origin")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/account":
			_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
		case "GET /v1/payment_intents/pi_order":
			_, _ = fmt.Fprint(w, `{"object":"payment_intent","id":"pi_order"}`)
		case "POST /v1/payment_intents":
			amount := r.FormValue("amount")
			paymentID := id
			if amount == "1201" {
				paymentID = otherID
			}
			if r.Header.Get("Authorization") != "Bearer rk_test_writer" || r.Header.Get("Idempotency-Key") != "create:"+paymentID {
				t.Error("request without write permission or key")
			}
			calls.Add(1)
			if r.FormValue("currency") != "usd" || r.FormValue("confirmation_method") != "manual" ||
				r.FormValue("capture_method") != "automatic" || r.FormValue("confirm") != "false" || r.FormValue("allowed_payment_method_types[0]") != "card" {
				t.Error("unexpected create parameters")
			}
			if amount == "1201" {
				_, _ = fmt.Fprint(w, `{"object":"payment_intent","id":"pi_order","amount":1201,"currency":"usd","capture_method":"manual","confirmation_method":"manual","livemode":false,"amount_received":0,"status":"requires_payment_method"}`)
				return
			}
			panic(http.ErrAbortHandler)
		case "POST /v1/payment_intents/pi_order/confirm":
			if r.Header.Get("Authorization") != "Bearer rk_test_writer" || r.Header.Get("Idempotency-Key") != "confirm:"+id {
				t.Error("request without write permission or key")
			}
			calls.Add(1)
			panic(http.ErrAbortHandler)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	})
	file := filepath.Join(t.TempDir(), "key")
	source := stripe.Source{AccountID: "acct_shop"}
	for _, writer := range []bool{false, true} {
		value, load := "rk_test_reader", stripeclient.LoadReadKey
		want := stripeclient.ErrAccount
		if writer {
			value, load, want = "rk_test_writer", stripeclient.LoadWriteKey, stripeclient.ErrUnavailable
		}
		if err := os.WriteFile(file, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := load(stripe.Source{AccountID: source.AccountID, LiveMode: true}, file); !errors.Is(err, stripeclient.ErrAccount) {
			t.Fatalf("live mode accepted: %v", err)
		}
		key, err := load(source, file)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(fmt.Sprintf("%+v %#v", key, key), value) {
			t.Fatal("key in diagnostics")
		}
		client, err := key.Open(ctx, source.AccountID, base)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.CloseIdleConnections)
		if writer {
			cancelled, cancel := context.WithCancelCause(ctx)
			cancel(errors.New("worker stopped"))
			if _, err := key.Open(cancelled, source.AccountID, base); !errors.Is(err, context.Canceled) {
				t.Errorf("account cancellation: %v", err)
			}
			if intentID, err := client.Create(cancelled, id, 1200, "USD"); intentID != "" || !errors.Is(err, context.Canceled) {
				t.Errorf("create cancellation: %v", err)
			}
			if _, err := client.Confirm(cancelled, id, "pi_order"); !errors.Is(err, context.Canceled) {
				t.Errorf("confirm cancellation: %v", err)
			}
		}
		if _, err := client.Retrieve(ctx, "pi_order"); err != nil {
			t.Fatal(err)
		}
		if intentID, err := client.Create(ctx, id, 1200, "USD"); intentID != "" || !errors.Is(err, want) {
			t.Fatalf("create: %v", err)
		}
		if writer {
			intentID, err := client.Create(ctx, otherID, 1201, "USD")
			if intentID != "" || !errors.Is(err, stripeclient.ErrCreateConflict) {
				t.Fatalf("unexpected capture method returned intent %q, err=%v", intentID, err)
			}
		}
		if _, err := client.Confirm(ctx, id, "pi_order"); !errors.Is(err, want) {
			t.Fatalf("confirm: %v", err)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("POST count= %d", calls.Load())
	}
}

func TestClientRedaction(t *testing.T) {
	const secret = "rk_test_canary_7319_secret_value"
	file := filepath.Join(t.TempDir(), "write.key")
	if err := os.WriteFile(file, []byte(secret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := stripeclient.LoadWriteKey(stripe.Source{AccountID: "acct_shop"}, file)
	if err != nil {
		t.Fatal(err)
	}
	var sawAuth atomic.Bool
	transport := testTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/account" && r.Header.Get("Authorization") == "Bearer "+secret {
			sawAuth.Store(true)
		}
		_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
	})
	client, err := key.Open(t.Context(), "acct_shop", transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	if !sawAuth.Load() {
		t.Fatal("open did not authenticate with the configured canary key")
	}

	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("stripe", "client", client, "nil_client", (*stripeclient.Client)(nil))

	if got := fmt.Sprint(any(client)); got != "[redacted]" {
		t.Errorf("fmt.Sprint(client) = %q, want [redacted]", got)
	}
	if got := fmt.Sprintf("%+v", client); got != "[redacted]" {
		t.Errorf("fmt.Sprintf(%%+v, client) = %q, want [redacted]", got)
	}
	if got := fmt.Sprintf("%#v", client); got != "stripeclient.Client{[redacted]}" {
		t.Errorf("fmt.Sprintf(%%#v, client) = %q, want stripeclient.Client{[redacted]}", got)
	}
	if got := fmt.Sprint(any(*client)); got != "[redacted]" {
		t.Errorf("fmt.Sprint(*client) = %q, want [redacted]", got)
	}
	if got := fmt.Sprintf("%#v", *client); got != "stripeclient.Client{[redacted]}" {
		t.Errorf("fmt.Sprintf(%%#v, *client) = %q, want stripeclient.Client{[redacted]}", got)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, `"client":"[redacted]"`) || !strings.Contains(logs, `"nil_client":"[redacted]"`) {
		t.Errorf("slog output did not redact client: %s", logs)
	}
	combined := fmt.Sprintf("%v %+v %#v %v %#v %s", client, client, client, *client, *client, logs)
	if strings.Contains(combined, secret) {
		t.Fatalf("secret canary leaked in diagnostics: %s", combined)
	}
}
