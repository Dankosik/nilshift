package stripepay

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

func testTransport(t *testing.T, handler http.HandlerFunc) http.RoundTripper {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	transport := server.Client().Transport.(*http.Transport).Clone()
	transport.TLSClientConfig.ServerName = "example.com"
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	t.Cleanup(transport.CloseIdleConnections)
	return transport
}

func TestStripeAccount(t *testing.T) {
	transport := testTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.RequestURI() != "/v1/account" || r.Host != "api.stripe.com" ||
			r.Header.Get("Authorization") != "Bearer rk_test_fixture" {
			t.Error("unexpected Stripe request")
		}
		_, _ = w.Write([]byte(`{"object":"account","id":"acct_shop"}`))
	})
	if _, err := newClient(t.Context(), "acct_shop", "rk_test_fixture", transport); err != nil {
		t.Fatal(err)
	}
	if _, err := newClient(t.Context(), "acct_other", "rk_test_fixture", transport); !errors.Is(err, ErrAccount) {
		t.Fatalf("mismatched Stripe account returned %v", err)
	}
}
