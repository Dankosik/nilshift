package bearertest

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web"
)

// LoopbackAddress reserves and immediately releases an ephemeral 127.0.0.1 TCP
// address for configuring test servers.
func LoopbackAddress(t testing.TB) string {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// RouteFixture holds the server, bearer identity config, and protected route
// group passed to CheckRouteScopes runners.
type RouteFixture struct {
	Server   service.Server
	Identity identity.BearerConfig
	Routes   []web.Routes
}

// CheckRouteScopes starts run with a multi-scope protected route and verifies
// missing token (401), partial scope (403), and full scopes (204).
func CheckRouteScopes(t *testing.T, caFile string, run func(context.Context, RouteFixture) error) {
	t.Helper()
	issuer := NewIssuer(t)
	auth := identity.BearerConfig{
		TrustSource: issuer.TrustSource(t),
		ClientID:    "orders-web",
		Audience:    "orders-api",
	}
	server := service.Server{
		ListenOn: LoopbackAddress(t), TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8,
	}
	var calls atomic.Int32
	policy := web.RoutePolicy{
		Scopes: []string{"orders.read", "orders.cancel"},
		Protect: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				next.ServeHTTP(w, r)
			})
		},
	}
	routes := []web.Routes{{
		Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
			register("POST /orders/cancel", "cancel", []string{"orders.cancel", "orders.read"}, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
		},
		Policies: map[string]web.RoutePolicy{"cancel": policy},
	}}
	baseURL := "https://" + server.ListenOn
	client := ReadyClient(t, caFile, baseURL, func(ctx context.Context) error {
		return run(ctx, RouteFixture{Server: server, Identity: auth, Routes: routes})
	})
	for _, tc := range []struct {
		name      string
		token     string
		wantCode  int
		wantCalls int32
	}{
		{"missing_token", "", http.StatusUnauthorized, 0},
		{"missing_scope", issuer.AccessToken(t, auth.Profile, "alice", "orders.read"), http.StatusForbidden, 0},
		{"all_scopes", issuer.AccessToken(t, auth.Profile, "alice", "orders.read", "orders.cancel"), http.StatusNoContent, 1},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/orders/cancel", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if resp.StatusCode != tc.wantCode || calls.Load() != tc.wantCalls {
			t.Fatalf("%s: status=%d calls=%d body=%s", tc.name, resp.StatusCode, calls.Load(), body)
		}
		if tc.wantCode == http.StatusForbidden && !strings.Contains(string(body), `"code":"forbidden"`) {
			t.Fatalf("%s: body=%s", tc.name, body)
		}
	}
}

// ReadyClient starts run in a background goroutine, polls baseURL+"/readyz"
// over TLS 1.3 trusting caFile (SNI "server.test") until 200 OK, and asserts
// clean shutdown on t.Cleanup.
func ReadyClient(t *testing.T, caFile, baseURL string, run func(context.Context) error) *http.Client {
	t.Helper()
	roots, err := tlsroots.LoadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       2 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	t.Cleanup(client.CloseIdleConnections)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- run(t.Context())
	}()
	t.Cleanup(func() {
		if err := <-done; err != nil {
			t.Errorf("shutdown = %v", err)
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("server exited before ready: %v", err)
		default:
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/readyz", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return client
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("server at %s did not become ready", baseURL)
	return nil
}
