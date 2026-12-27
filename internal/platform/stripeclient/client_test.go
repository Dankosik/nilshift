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
		case "POST /v1/payment_intents", "POST /v1/payment_intents/pi_order/confirm":
			if r.Header.Get("Authorization") != "Bearer rk_test_writer" || r.Header.Get("Idempotency-Key") == "" {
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
		value, load := "rk_test_reader", stripeclient.ReadKey
		want := stripeclient.ErrAccount
		if writer {
			value, load, want = "rk_test_writer", stripeclient.WriteKey, stripeclient.ErrUnavailable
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
		if _, err := client.Confirm(ctx, id, "pi_order"); !errors.Is(err, want) {
			t.Fatalf("confirm: %v", err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("POST count= %d", calls.Load())
	}
}
