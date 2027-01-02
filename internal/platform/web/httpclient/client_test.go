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

	"example.com/backend/internal/platform/web/httpclient"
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
	t.Parallel()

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
	t.Parallel()

	base := parseURL(t, "https://rates.test")
	if c, err := httpclient.Restrict(base, nil, limits()); c != nil || err == nil {
		t.Fatalf("Restrict(nil transport) = (%v, %v), want error", c, err)
	}
	c, err := httpclient.Restrict(base, emptyResponseTransport{}, limits())
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"https://rates.test", "https://rates.test:443"} {
		resp, err := c.Get(target)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		if closeErr := resp.Body.Close(); err != nil || closeErr != nil || len(body) != 0 || resp.StatusCode != http.StatusNoContent {
			t.Fatalf("%s: unexpected empty response: status %d, bytes %d, read %v, close %v", target, resp.StatusCode, len(body), err, closeErr)
		}
	}
}

func TestRestrict(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/next", http.StatusFound)
		case "/overflow":
			_, _ = io.WriteString(w, "123456789")
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
		}
	}))
	server.StartTLS()

	base := parseURL(t, server.URL)
	rt := server.Client().Transport
	l := limits()

	for _, tc := range []struct {
		name   string
		u      url.URL
		base   http.RoundTripper
		limits httpclient.Limits
	}{
		{"invalid_url", parseURL(t, "http://private-canary.test"), rt, l},
		{"nil_transport", base, nil, l},
		{"zero_limits", parseURL(t, "https://private-canary.test"), rt, httpclient.Limits{}},
		{"zero_timeout", parseURL(t, "https://private-canary.test"), rt, httpclient.Limits{Timeout: 0, MaxResponseBytes: l.MaxResponseBytes}},
		{"negative_timeout", parseURL(t, "https://private-canary.test"), rt, httpclient.Limits{Timeout: -time.Second, MaxResponseBytes: l.MaxResponseBytes}},
		{"zero_max_bytes", parseURL(t, "https://private-canary.test"), rt, httpclient.Limits{Timeout: l.Timeout, MaxResponseBytes: 0}},
		{"negative_max_bytes", parseURL(t, "https://private-canary.test"), rt, httpclient.Limits{Timeout: l.Timeout, MaxResponseBytes: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, err := httpclient.Restrict(tc.u, tc.base, tc.limits)
			if c != nil || err == nil || strings.Contains(err.Error(), "private-canary") {
				t.Fatalf("Restrict(%s) = (%v, %v), want redacted error", tc.name, c, err)
			}
		})
	}

	c, err := httpclient.Restrict(base, rt, l)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.CloseIdleConnections)
	if c.Timeout != l.Timeout {
		t.Fatalf("Restrict client timeout = %v, want %v", c.Timeout, l.Timeout)
	}

	resp, err := c.Get(server.URL + "/redirect")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound || calls.Load() != 1 {
		t.Fatalf("Restrict followed redirect: status %d, calls %d", resp.StatusCode, calls.Load())
	}

	resp, err = c.Get(server.URL + "/overflow")
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if over, ok := errors.AsType[*http.MaxBytesError](readErr); !ok || over.Limit != l.MaxResponseBytes || string(got) != "12345678" {
		t.Fatalf("Restrict response cap: body %q, err %v, want limit %d", got, readErr, l.MaxResponseBytes)
	}
}

func TestConfiguration(t *testing.T) {
	t.Parallel()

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
		"https:private-canary", "https://private-canary.test?",
		"https://api.test/?q=private-canary", "https://api.test/#private-canary",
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
	t.Parallel()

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

	if resp, err := c.Transport.RoundTrip(nil); err == nil {
		resp.Body.Close()
		t.Fatal("accepted nil request")
	}
	nilURLBody := &requestBody{Reader: strings.NewReader("payload")}
	if resp, err := c.Transport.RoundTrip(&http.Request{Body: nilURLBody}); err == nil {
		resp.Body.Close()
		t.Fatal("accepted nil URL request")
	}
	if !nilURLBody.closed.Load() {
		t.Fatal("nil URL request did not close body")
	}

	for _, tc := range []struct {
		name   string
		change func(*http.Request)
	}{
		{"scheme", func(r *http.Request) { r.URL.Scheme = "http" }},
		{"host", func(r *http.Request) { r.URL.Host = "localhost:" + r.URL.Port() }},
		{"port", func(r *http.Request) { r.URL.Host = other.Listener.Addr().String() }},
		{"userinfo", func(r *http.Request) { r.URL.User = url.User("someone") }},
		{"opaque", func(r *http.Request) { r.URL.Opaque = "//another.test" }},
		{"host_override", func(r *http.Request) { r.Host = "another.test:" + r.URL.Port() }},
		{"host_port", func(r *http.Request) { r.Host = r.URL.Hostname() }},
		{"host_suffix", func(r *http.Request) { r.Host = r.URL.Host + ":443" }},
		{"fragment", func(r *http.Request) { r.URL.Fragment = "fragment" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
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
			tc.change(r)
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
	t.Parallel()

	const maxBytes = 128
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size := maxBytes + 1
		if r.URL.Path == "/exact" {
			size = maxBytes
		}
		body := strings.Repeat("x", size)
		if r.URL.Path == "/gzip" {
			w.Header().Set("Content-Encoding", "gzip")
			compressed := gzip.NewWriter(w)
			_, _ = io.WriteString(compressed, body)
			if err := compressed.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	}))
	server.StartTLS()
	l := limits()
	l.MaxResponseBytes = maxBytes
	c := newClient(t, parseURL(t, server.URL), trust(server), l)

	for _, tc := range []struct {
		name   string
		method string
		size   int
	}{
		{"exact", http.MethodGet, maxBytes},
		{"extra", http.MethodGet, maxBytes + 1},
		{"gzip", http.MethodGet, maxBytes + 1},
		{"head", http.MethodHead, maxBytes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req, err := http.NewRequestWithContext(t.Context(), tc.method, server.URL+"/"+tc.name, http.NoBody)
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
			if resp.StatusCode != http.StatusOK || resp.Uncompressed != (tc.name == "gzip") {
				t.Fatalf("status %d, uncompressed %t", resp.StatusCode, resp.Uncompressed)
			}
			if tc.method == http.MethodHead {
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

type closeTrackingTransport struct {
	base   http.RoundTripper
	closed atomic.Bool
}

func (t *closeTrackingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.base.RoundTrip(req)
}

func (t *closeTrackingTransport) CloseIdleConnections() {
	t.closed.Store(true)
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func TestStreamingTransport(t *testing.T) {
	t.Parallel()

	payload := strings.Repeat("s", 4096)
	var calls atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/upgrade" {
			w.Header().Set("Connection", "Upgrade")
			w.Header().Set("Upgrade", "websocket")
			w.WriteHeader(http.StatusSwitchingProtocols)
			return
		}
		_, _ = io.WriteString(w, payload)
	}))
	server.StartTLS()

	baseURL := parseURL(t, server.URL)
	if rt, err := httpclient.StreamingTransport(baseURL, nil); rt != nil || err == nil {
		t.Fatalf("StreamingTransport(nil) = (%v, %v), want error", rt, err)
	}
	if rt, err := httpclient.StreamingTransport(parseURL(t, "http://canary.test"), server.Client().Transport); rt != nil || err == nil || strings.Contains(err.Error(), "canary") {
		t.Fatalf("StreamingTransport(http) = (%v, %v), want redacted error", rt, err)
	}

	tracked := &closeTrackingTransport{base: server.Client().Transport}
	rt, err := httpclient.StreamingTransport(baseURL, tracked)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Transport:     rt,
		Timeout:       limits().Timeout,
		CheckRedirect: httpclient.NoRedirect,
	}
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/stream", strings.NewReader("body"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	if closeErr := resp.Body.Close(); err != nil || closeErr != nil || string(got) != payload {
		t.Fatalf("stream response: bytes=%d err=%v close=%v", len(got), err, closeErr)
	}
	if req.GetBody == nil {
		t.Fatal("caller lost GetBody")
	}

	foreignBody := &requestBody{Reader: strings.NewReader("payload")}
	foreign, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://other.test/stream", foreignBody)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := rt.RoundTrip(foreign); err == nil {
		resp.Body.Close()
		t.Fatal("streaming transport accepted foreign host")
	}
	if !foreignBody.closed.Load() || calls.Load() != 1 {
		t.Fatalf("foreign request: closed=%t calls=%d", foreignBody.closed.Load(), calls.Load())
	}

	if resp, err := rt.RoundTrip(nil); err == nil {
		resp.Body.Close()
		t.Fatal("streaming transport accepted nil request")
	}

	if resp, err := client.Get(server.URL + "/upgrade"); err == nil {
		resp.Body.Close()
		t.Fatal("streaming transport accepted 101 upgrade")
	}

	client.CloseIdleConnections()
	if !tracked.closed.Load() {
		t.Fatal("CloseIdleConnections did not reach underlying transport")
	}
}
