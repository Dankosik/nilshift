package httpclient_test

import (
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/httpclient"
)

func limits() httpclient.Limits {
	return httpclient.Limits{Timeout: 5 * time.Second, MaxResponseHeaderBytes: 1024, MaxResponseBytes: 8}
}

func trust(server *httptest.Server) *x509.CertPool {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return roots
}

func parseURL(t *testing.T, raw string) url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return *u
}

func newClient(t *testing.T, base url.URL, roots *x509.CertPool, l httpclient.Limits) *http.Client {
	t.Helper()
	c, err := httpclient.New(base, roots, l)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func TestConfiguration(t *testing.T) {
	server := httptest.NewTestServer(t, nil)
	server.StartTLS()
	roots := trust(server)
	base := parseURL(t, "https://private-canary.test/v1/")
	l := limits()
	c := newClient(t, base, roots, l)
	if c.Timeout != l.Timeout {
		t.Fatalf("client timeout = %v", c.Timeout)
	}
	reject := func(u url.URL, pool *x509.CertPool, bounds httpclient.Limits) {
		t.Helper()
		client, err := httpclient.New(u, pool, bounds)
		if err == nil || client != nil || strings.Contains(err.Error(), "private-canary") {
			t.Errorf("unsafe configuration result for %q, limits %+v: %v, %v", u.String(), bounds, client, err)
		}
	}
	for _, raw := range []string{
		"/private-canary", "http://private-canary.test", "https://private-canary@api.test",
		"https:private-canary", "https://private-canary.test:", "https://private-canary.test:0",
		"https://private-canary.test:0443", "https://private-canary.test:65536",
		"https://private-canary.test?", "https://api.test/?q=private-canary", "https://api.test/#private-canary",
	} {
		reject(parseURL(t, raw), roots, l)
	}
	ambiguous := base
	ambiguous.Opaque = "//another.test"
	reject(ambiguous, roots, l)
	reject(base, nil, l)
	reject(base, x509.NewCertPool(), l)
	for _, n := range []int64{0, -1} {
		bounds := l
		bounds.Timeout = time.Duration(n)
		reject(base, roots, bounds)
		bounds = l
		bounds.MaxResponseHeaderBytes = n
		reject(base, roots, bounds)
		bounds = l
		bounds.MaxResponseBytes = n
		reject(base, roots, bounds)
	}
}

func TestRequestDestination(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.RequestURI() != "/v1/list?q=abc" {
			t.Errorf("unexpected request %q", r.URL.RequestURI())
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.StartTLS()
	other := httptest.NewTestServer(t, server.Config.Handler)
	other.StartTLS()
	c := newClient(t, parseURL(t, server.URL+"/v1"), trust(server), limits())
	target := server.URL + "/v1/list?q=abc"
	resp, err := c.Get(target)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || calls.Load() != 1 {
		t.Fatalf("allowed request: status %d, calls %d", resp.StatusCode, calls.Load())
	}

	for name, change := range map[string]func(*http.Request){
		"scheme":        func(r *http.Request) { r.URL.Scheme = "http" },
		"host":          func(r *http.Request) { r.URL.Host = "localhost:" + r.URL.Port() },
		"port":          func(r *http.Request) { r.URL.Host = other.Listener.Addr().String() },
		"userinfo":      func(r *http.Request) { r.URL.User = url.User("someone") },
		"opaque":        func(r *http.Request) { r.URL.Opaque = "//another.test" },
		"host override": func(r *http.Request) { r.Host = "another.test:" + r.URL.Port() },
		"host port":     func(r *http.Request) { r.Host = r.URL.Hostname() },
	} {
		t.Run(name, func(t *testing.T) {
			var connections atomic.Int32
			ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
				GetConn: func(string) { connections.Add(1) },
			})
			body := &requestBody{Reader: strings.NewReader("payload")}
			r, err := http.NewRequestWithContext(ctx, http.MethodPost, target, body)
			if err != nil {
				t.Fatal(err)
			}
			r.Host = ""
			change(r)
			if resp, err := c.Do(r); err == nil {
				resp.Body.Close()
				t.Fatal("sent invalid request")
			}
			if connections.Load() != 0 || !body.closed.Load() || calls.Load() != 1 {
				t.Fatalf("connections %d, closed %t, calls %d", connections.Load(), body.closed.Load(), calls.Load())
			}
		})
	}
}

type requestBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *requestBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestResponseLimit(t *testing.T) {
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, "123456789")
	}))
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), limits())
	resp, err := c.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if _, ok := errors.AsType[*http.MaxBytesError](err); !ok || string(got) != "12345678" || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got status %d, body %q, err %v", resp.StatusCode, got, err)
	}
}
