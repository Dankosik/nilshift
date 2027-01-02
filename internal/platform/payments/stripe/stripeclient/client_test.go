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
	"example.com/backend/internal/platform/service/configerr"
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
	type createCase struct {
		name, from, to, wantID string
		wantErr                error
	}
	cases := []createCase{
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
		{"capture", `"capture_method":"automatic"`, `"capture_method":"manual"`, "", stripeclient.ErrCreateConflict},
		{"status", "requires_payment_method", "requires_confirmation", "", stripeclient.ErrCreateConflict},
		{"charge", "}", `,"latest_charge":"ch_order"}`, "", stripeclient.ErrCreateConflict},
		{"method", "}", `,"payment_method":"pm_card_visa"}`, "", stripeclient.ErrCreateConflict},
	}
	replies := make(chan string, 1)
	transport := testTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/account" {
			_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
			return
		}
		_, _ = fmt.Fprint(w, <-replies)
	})
	client, err := writerKey(t).Open(t.Context(), "acct_shop", transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			replies <- strings.Replace(created, tc.from, tc.to, 1)
			got, err := client.Create(t.Context(), uuid.NewV7().String(), 100, "USD")
			if got != tc.wantID || !errors.Is(err, tc.wantErr) {
				t.Fatalf("Create returned %q, %v, want %q, %v", got, err, tc.wantID, tc.wantErr)
			}
		})
	}
}

func TestStripeWriteResponses(t *testing.T) {
	type writeCase struct {
		name   string
		status int
		retry  bool
		want   error
	}
	cases := []writeCase{
		{"accepted_without_result", http.StatusAccepted, false, stripeclient.ErrUnavailable},
		{"redirect", http.StatusFound, false, stripeclient.ErrUnavailable},
		{"authentication", http.StatusUnauthorized, false, stripeclient.ErrAccess},
		{"permission", http.StatusForbidden, false, stripeclient.ErrAccess},
		{"invalid", http.StatusBadRequest, false, stripeclient.ErrInvalidRequest},
		{"retryable", http.StatusBadRequest, true, stripeclient.ErrUnavailable},
		{"rate_limit", http.StatusTooManyRequests, false, stripeclient.ErrUnavailable},
	}
	replies := make(chan writeCase, 2)
	transport := testTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/account" {
			_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
			return
		}
		tc := <-replies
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
	client, err := writerKey(t).Open(t.Context(), "acct_shop", transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := uuid.NewV7().String()
			replies <- tc
			if intentID, err := client.Create(t.Context(), id, 100, "USD"); intentID != "" || !errors.Is(err, tc.want) || strings.Contains(err.Error(), "private_provider_details") {
				t.Errorf("unexpected create result: %q, %v", intentID, err)
			}
			replies <- tc
			if intent, err := client.Confirm(t.Context(), id, "pi_order"); intent != nil || !errors.Is(err, tc.want) || strings.Contains(err.Error(), "private_provider_details") {
				t.Errorf("unexpected confirm result: %v, %v", intent, err)
			}
		})
	}
}

func TestScopedTestKeys(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	id := uuid.NewV7().String()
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
			if r.Header.Get("Authorization") != "Bearer rk_test_writer" || r.Header.Get("Idempotency-Key") != "create:"+id {
				t.Error("request without write permission or key")
			}
			calls.Add(1)
			if r.FormValue("currency") != "usd" || r.FormValue("confirmation_method") != "manual" ||
				r.FormValue("capture_method") != "automatic" || r.FormValue("confirm") != "false" || r.FormValue("allowed_payment_method_types[0]") != "card" {
				t.Error("unexpected create parameters")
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
		if intentID, err := client.Create(ctx, id, 0, "USD"); intentID != "" || !errors.Is(err, stripeclient.ErrAccount) {
			t.Fatalf("zero amount create: %q, %v", intentID, err)
		}
		if intentID, err := client.Create(ctx, id, 1200, "USD"); intentID != "" || !errors.Is(err, want) {
			t.Fatalf("create: %v", err)
		}
		if _, err := client.Confirm(ctx, id, "pi_order"); !errors.Is(err, want) {
			t.Fatalf("confirm: %v", err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("POST count= %d", calls.Load())
	}
}

func TestClientRedaction(t *testing.T) {
	t.Parallel()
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

func TestZeroValuesFailClosed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	id := uuid.NewV7().String()

	var zeroKey stripeclient.Key
	if _, err := zeroKey.Prepare("", nil); !errors.Is(err, stripeclient.ErrAccount) {
		t.Errorf("zero Key.Prepare returned %v, want ErrAccount", err)
	}
	if _, err := zeroKey.Open(ctx, "acct_shop", nil); !errors.Is(err, stripeclient.ErrAccount) {
		t.Errorf("zero Key.Open returned %v, want ErrAccount", err)
	}

	for _, tc := range []struct {
		name   string
		client *stripeclient.Client
	}{
		{"nil_client", nil},
		{"zero_client", &stripeclient.Client{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.client.CloseIdleConnections()
			if intentID, err := tc.client.Create(ctx, id, 100, "USD"); intentID != "" || !errors.Is(err, stripeclient.ErrAccount) {
				t.Errorf("Create returned %q, %v, want ErrAccount", intentID, err)
			}
			if intent, err := tc.client.Confirm(ctx, id, "pi_order"); intent != nil || !errors.Is(err, stripeclient.ErrAccount) {
				t.Errorf("Confirm returned %v, %v, want ErrAccount", intent, err)
			}
			if intent, err := tc.client.Retrieve(ctx, "pi_order"); intent != nil || !errors.Is(err, stripeclient.ErrAccount) {
				t.Errorf("Retrieve returned %v, %v, want ErrAccount", intent, err)
			}
		})
	}
}

func TestLoadKeyValidationAndAccountVerification(t *testing.T) {
	t.Parallel()
	source := stripe.Source{AccountID: "acct_shop"}
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := stripeclient.LoadReadKey(source, missing); !errors.Is(err, stripe.ErrConfig) {
		t.Fatalf("missing key file err = %v, want stripe.ErrConfig", err)
	} else if diag, ok := configerr.Diagnostic(err); !ok || diag != "configuration_invalid component=stripe field=ReadKeyFile reason=unreadable" {
		t.Fatalf("missing key file diagnostic = %q (ok=%t)", diag, ok)
	}
	file := filepath.Join(t.TempDir(), "key")
	if _, err := stripeclient.LoadReadKey(stripe.Source{AccountID: "not_an_account"}, file); !errors.Is(err, stripeclient.ErrAccount) {
		t.Fatalf("invalid account ID err = %v, want ErrAccount", err)
	}
	for _, badKey := range []string{"sk_test_secret", "rk_live_secret", "rk_test_"} {
		if err := os.WriteFile(file, []byte(badKey), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := stripeclient.LoadWriteKey(source, file); !errors.Is(err, stripe.ErrConfig) {
			t.Fatalf("bad key %q err = %v, want stripe.ErrConfig", badKey, err)
		} else if diag, ok := configerr.Diagnostic(err); !ok || diag != "configuration_invalid component=stripe field=WriteKeyFile reason=invalid" {
			t.Fatalf("bad key %q diagnostic = %q (ok=%t)", badKey, diag, ok)
		}
	}

	key := writerKey(t)
	if _, err := key.Prepare("acct_other", &http.Transport{}); !errors.Is(err, stripeclient.ErrAccount) {
		t.Fatalf("Prepare(mismatched account) err = %v, want ErrAccount", err)
	}
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"wrong_status", http.StatusAccepted, `{"object":"account","id":"acct_shop"}`, stripeclient.ErrUnavailable},
		{"wrong_object", http.StatusOK, `{"object":"customer","id":"acct_shop"}`, stripeclient.ErrAccount},
		{"wrong_account_id", http.StatusOK, `{"object":"account","id":"acct_other"}`, stripeclient.ErrAccount},
		{"duplicate_account_id", http.StatusOK, `{"object":"account","id":"acct_other","id":"acct_shop"}`, stripeclient.ErrAccount},
		{"malformed_json", http.StatusOK, `{`, stripeclient.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			transport := testTransport(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, tc.body)
			})
			if _, err := key.Open(t.Context(), "acct_shop", transport); !errors.Is(err, tc.want) {
				t.Fatalf("Open() err = %v, want %v", err, tc.want)
			}
		})
	}
}
