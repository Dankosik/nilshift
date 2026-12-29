package stripeclient_test

import (
	"context"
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
	"uuid"

	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestScopedTestKeys(t *testing.T) {
	ctx := t.Context()
	id := uuid.NewV7().String()
	otherID := uuid.NewV7().String()
	rejected := uuid.NewV7().String()
	unrelated := uuid.NewV7().String()
	var calls atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "api.stripe.com" || r.TLS == nil {
			t.Error("unexpected SDK origin")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/account":
			_, _ = fmt.Fprint(w, `{"object":"account","id":"acct_shop"}`)
		case "GET /v1/payment_intents/pi_order":
			_, _ = fmt.Fprint(w, `{"object":"payment_intent","id":"pi_order"}`)
		case "POST /v1/payment_intents":
			switch r.Header.Get("Idempotency-Key") {
			case "create:" + rejected:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"amount_too_large","param":"amount"}}`)
				return
			case "create:" + unrelated:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"currency_not_supported","param":"currency"}}`)
				return
			}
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
				_, _ = fmt.Fprint(w, `{"object":"payment_intent","id":"pi_order","amount":1201,"currency":"usd","capture_method":"manual","confirmation_method":"manual"}`)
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
		if _, err := client.Retrieve(ctx, "pi_order"); err != nil {
			t.Fatal(err)
		}
		if _, err := client.Create(ctx, id, 1200, "USD"); !errors.Is(err, want) {
			t.Fatalf("create: %v", err)
		}
		if writer {
			if _, err := client.Create(ctx, rejected, 999_999_999_999, "USD"); !errors.Is(err, stripeclient.ErrAmountRejected) {
				t.Errorf("amount refusal: %v", err)
			}
			if _, err := client.Create(ctx, unrelated, 1200, "USD"); !errors.Is(err, stripeclient.ErrUnavailable) {
				t.Errorf("unrelated refusal released payment: %v", err)
			}
			stopping, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := client.Create(stopping, id, 1200, "USD"); !errors.Is(err, context.Canceled) {
				t.Errorf("interrupted create: %v", err)
			}
			if _, err := client.Confirm(stopping, id, "pi_order"); !errors.Is(err, context.Canceled) {
				t.Errorf("interrupted confirm: %v", err)
			}
			intent, err := client.Create(ctx, otherID, 1201, "USD")
			if err != nil || intent == nil || intent.ID != "pi_order" {
				t.Fatalf("create failed to return provider response: %v", err)
			}
			if stripeclient.MatchesCreateTerms(intent, 1201, "USD") {
				t.Fatal("mismatched capture method accepted")
			}
			intent.CaptureMethod = "automatic"
			if !stripeclient.MatchesCreateTerms(intent, 1201, "USD") {
				t.Fatal("matching creation terms rejected")
			}
			if stripeclient.MatchesCreateTerms(intent, 1200, "USD") || stripeclient.MatchesCreateTerms(intent, 1201, "EUR") {
				t.Fatal("mismatched payment amount or currency accepted")
			}
			intent.ConfirmationMethod = "automatic"
			if stripeclient.MatchesCreateTerms(intent, 1201, "USD") {
				t.Fatal("automatic confirmation accepted")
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
