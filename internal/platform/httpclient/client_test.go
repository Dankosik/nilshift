package httpclient_test

import (
	"compress/gzip"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/httpclient"
)

func limits() httpclient.Limits {
	return httpclient.Limits{Timeout: 5 * time.Second, MaxResponseBytes: 8}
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

func TestParseBaseURL(t *testing.T) {
	const base = "https://rates.test:8443/gateway/a%2Fb"
	u, err := httpclient.ParseBaseURL(base)
	if err != nil || u.String() != base {
		t.Fatalf("lost base path: %v, %v", u, err)
	}
	for _, raw := range []string{
		base + "#", base + "?", base + "#canary", base + "?token=canary",
		base + "%zz", base + "\u0085", base + "\xff", "https://canary@rates.test",
		"https://rates.test:0443", "http://rates.test", "/relative",
	} {
		if got, err := httpclient.ParseBaseURL(raw); got != nil || err == nil ||
			strings.Contains(err.Error(), "canary") || strings.Contains(err.Error(), "rates.test") {
			t.Errorf("unsafe base URL result for %q: %v, %v", raw, got, err)
		}
	}
}

type emptyResponseTransport struct{}

func (emptyResponseTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusNoContent}, nil
}

func TestRestrictAcceptsEmptyResponse(t *testing.T) {
	base := parseURL(t, "https://rates.test")
	c, err := httpclient.Restrict(base, emptyResponseTransport{}, limits())
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Get(base.String())
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	if closeErr := resp.Body.Close(); err != nil || closeErr != nil || len(body) != 0 || resp.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected empty response: status %d, bytes %d, read %v, close %v", resp.StatusCode, len(body), err, closeErr)
	}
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
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = ""
	resp, err := c.Do(req)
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
		"host suffix":   func(r *http.Request) { r.Host = r.URL.Host + ":443" },
		"fragment":      func(r *http.Request) { r.URL.Fragment = "fragment" },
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
	const maxBytes = 128
	for _, tc := range []struct {
		name   string
		size   int
		status int
	}{
		{"exact", maxBytes, http.StatusOK},
		{"extra", maxBytes + 1, http.StatusOK},
		{"error", maxBytes + 1, http.StatusBadRequest},
		{"chunked", maxBytes + 1, http.StatusOK},
		{"gzip", maxBytes + 1, http.StatusOK},
		{"head", maxBytes + 1, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				body := strings.Repeat("x", tc.size)
				switch tc.name {
				case "gzip":
					w.Header().Set("Content-Encoding", "gzip")
					compressed := gzip.NewWriter(w)
					_, _ = io.WriteString(compressed, body)
					if err := compressed.Close(); err != nil {
						t.Error(err)
					}
					return
				case "chunked":
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Error(err)
					}
				default:
					w.Header().Set("Content-Length", strconv.Itoa(tc.size))
					w.WriteHeader(tc.status)
				}
				_, _ = io.WriteString(w, body)
			}))
			server.StartTLS()
			l := limits()
			l.MaxResponseBytes = maxBytes
			c := newClient(t, parseURL(t, server.URL), trust(server), l)
			method := http.MethodGet
			if tc.name == "head" {
				method = http.MethodHead
			}
			req, err := http.NewRequestWithContext(t.Context(), method, server.URL, http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := c.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(resp.Body)
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Error(closeErr)
			}
			if resp.StatusCode != tc.status || resp.Uncompressed != (tc.name == "gzip") || (tc.name == "chunked" && resp.ContentLength != -1) {
				t.Fatalf("status %d, length %d, uncompressed %t", resp.StatusCode, resp.ContentLength, resp.Uncompressed)
			}
			if method == http.MethodHead {
				if len(got) != 0 || err != nil || resp.ContentLength != int64(tc.size) {
					t.Fatalf("HEAD: length %d, body %q, err %v", resp.ContentLength, got, err)
				}
				return
			}
			if string(got) != strings.Repeat("x", maxBytes) {
				t.Fatalf("unexpected body %q", got)
			}
			if tc.size == maxBytes {
				if err != nil {
					t.Fatal(err)
				}
			} else if over, ok := errors.AsType[*http.MaxBytesError](err); !ok || over.Limit != maxBytes {
				t.Fatalf("missing overflow error: %v", err)
			}
		})
	}
}

func TestRestrictPreservesTransportHeaderLimit(t *testing.T) {
	for _, proto := range []string{"HTTP/1.1", "HTTP/2.0"} {
		t.Run(proto, func(t *testing.T) {
			server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Proto != proto {
					t.Errorf("negotiated %s", r.Proto)
				}
				w.Header().Set("X-Test", strings.Repeat("x", 4096))
				w.WriteHeader(http.StatusNoContent)
			}))
			server.EnableHTTP2 = proto == "HTTP/2.0"
			server.StartTLS()
			base := parseURL(t, server.URL)
			raw, ok := server.Client().Transport.(*http.Transport)
			if !ok {
				t.Fatal("missing TLS test transport")
			}
			client := func(limit int64) *http.Client {
				t.Helper()
				tr := raw.Clone()
				tr.MaxResponseHeaderBytes = limit
				c, err := httpclient.Restrict(base, tr, limits())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(c.CloseIdleConnections)
				return c
			}
			if resp, err := client(1024).Get(server.URL); err == nil {
				resp.Body.Close()
				t.Fatal("accepted oversized headers")
			}
			resp, err := client(8192).Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if len(resp.Header.Get("X-Test")) != 4096 {
				t.Fatal("missing header")
			}
		})
	}
}
