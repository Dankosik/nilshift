package httpclient_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTLSAndConnectionReuse(t *testing.T) {
	for _, tc := range []struct {
		proto   string
		version uint16
	}{
		{"HTTP/1.1", tls.VersionTLS12},
		{"HTTP/2.0", tls.VersionTLS13},
	} {
		t.Run(tc.proto, func(t *testing.T) {
			server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Peer", r.RemoteAddr)
				_, _ = io.WriteString(w, "ok")
			}))
			server.TLS = &tls.Config{MaxVersion: tc.version}
			server.EnableHTTP2 = tc.proto == "HTTP/2.0"
			server.StartTLS()
			c := newClient(t, parseURL(t, server.URL), trust(server), limits())
			get := func() string {
				t.Helper()
				resp, err := c.Get(server.URL)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || string(body) != "ok" || resp.StatusCode != http.StatusOK ||
					resp.Proto != tc.proto || resp.TLS.Version != tc.version {
					t.Fatalf("got %s, TLS %x, status %d, body %q, err %v", resp.Proto, resp.TLS.Version, resp.StatusCode, body, err)
				}
				return resp.Header.Get("Peer")
			}
			if first, second := get(), get(); first == "" || first != second {
				t.Fatalf("expected same peer, got %q and %q", first, second)
			}
		})
	}
}

func TestEnvironmentProxy(t *testing.T) {
	if os.Getenv("HTTPCLIENT_PROXY_CHILD") == "" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEnvironmentProxy$")
		cmd.Env = append(os.Environ(), "HTTPCLIENT_PROXY_CHILD=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("proxy subprocess: %v\n%s", err, output)
		}
		return
	}
	var hits, lookups atomic.Int32
	proxy := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != "provider.test:443" {
			t.Errorf("unexpected proxy request: %s %s", r.Method, r.Host)
		}
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	proxy.Start()
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("https_proxy", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		lookups.Add(1)
		return nil, errors.New("stop direct test lookup")
	}}
	control := &http.Client{Timeout: limits().Timeout, Transport: &http.Transport{Proxy: http.ProxyFromEnvironment}}
	defer control.CloseIdleConnections()
	const target = "https://provider.test:443"
	if resp, err := control.Get(target); err == nil {
		resp.Body.Close()
		t.Fatal("proxy should reject the control")
	}
	if hits.Load() != 1 || lookups.Load() != 0 {
		t.Fatalf("invalid control: proxy %d, direct lookups %d", hits.Load(), lookups.Load())
	}
	server := httptest.NewTestServer(t, nil)
	server.StartTLS()
	c := newClient(t, parseURL(t, "https://provider.test"), trust(server), limits())
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "provider.test"
	if resp, err := c.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("direct lookup should fail")
	}
	if hits.Load() != 1 || lookups.Load() == 0 {
		t.Fatalf("proxy %d, direct lookups %d", hits.Load(), lookups.Load())
	}
}

func TestTLSTrust(t *testing.T) {
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	server.StartTLS()
	base := parseURL(t, server.URL)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{IsCA: true, BasicConstraintsValid: true, NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(unrelated)
	c := newClient(t, base, roots, limits())
	roots.AddCert(server.Certificate())
	resp, err := c.Get(server.URL)
	if err == nil {
		resp.Body.Close()
		t.Fatal("accepted a root added after construction")
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); !ok {
		t.Fatalf("unexpected trust failure: %v", err)
	}
	resp, err = newClient(t, base, roots, limits()).Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	base.Host = net.JoinHostPort("localhost", base.Port())
	resp, err = newClient(t, base, roots, limits()).Get(base.String())
	if err == nil {
		resp.Body.Close()
		t.Fatal("accepted wrong certificate name")
	}
	if _, ok := errors.AsType[x509.HostnameError](err); !ok {
		t.Fatalf("unexpected name failure: %v", err)
	}
}

type trailerBody struct {
	io.ReadCloser
	trailer http.Header
}

func (b trailerBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if errors.Is(err, io.EOF) {
		b.trailer.Set("X-Upload-Status", "complete")
	}
	return n, err
}

func TestRequestTrailerSetDuringUpload(t *testing.T) {
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "payload" {
			t.Errorf("upload = %q, %v", body, err)
		}
		if got := r.Trailer.Get("X-Upload-Status"); got != "complete" {
			t.Errorf("upload trailer = %q, want complete", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), limits())
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = -1
	req.Trailer = http.Header{"X-Upload-Status": nil}
	req.Body = trailerBody{req.Body, req.Trailer}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if req.GetBody == nil {
		t.Fatal("caller lost GetBody")
	}
}

func TestProtocolSwitch(t *testing.T) {
	closed := make(chan struct{})
	var reached atomic.Bool
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Store(true)
		w.Header().Set("Connection", "Upgrade")
		w.Header().Set("Upgrade", "websocket")
		w.WriteHeader(http.StatusSwitchingProtocols)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			close(closed)
		}
	}
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), limits())
	if resp, err := c.Get(server.URL); err == nil {
		resp.Body.Close()
		t.Fatal("returned an upgraded connection as a finite response")
	}
	if !reached.Load() {
		t.Fatal("request did not reach provider")
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("upgraded connection stayed open")
	}
}

func TestRedirects(t *testing.T) {
	var calls atomic.Int32
	other := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		calls.Add(1)
	}))
	other.StartTLS()
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case "/same":
			http.Redirect(w, r, "/next", http.StatusFound)
		case "/other":
			http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
		}
	}))
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), limits())
	for path, status := range map[string]int{"/same": http.StatusFound, "/other": http.StatusTemporaryRedirect} {
		resp, err := c.Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != status || calls.Swap(0) != 1 {
			t.Fatalf("followed %q redirect, final status %d", path, resp.StatusCode)
		}
	}
}

func TestDeclinedRedirectReleasesReopenedBody(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Location", "/next")
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = io.WriteString(w, "moved")
	}))
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), limits())
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader("data"))
	if err != nil {
		t.Fatal(err)
	}
	var reopened *requestBody
	req.GetBody = func() (io.ReadCloser, error) {
		reopened = &requestBody{Reader: strings.NewReader("data")}
		return reopened, nil
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusTemporaryRedirect || string(body) != "moved" || calls.Load() != 1 {
		t.Fatalf("redirect: status %d, body %q, calls %d, err %v", resp.StatusCode, body, calls.Load(), err)
	}
	if reopened != nil && !reopened.closed.Load() {
		t.Fatal("declined redirect leaked the reopened request body")
	}
}

func TestCloseIdleConnections(t *testing.T) {
	release := make(chan struct{})
	closed := make(chan string, 2)
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Peer", r.RemoteAddr)
		if r.URL.Path == "/hold" {
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = io.WriteString(w, "ok")
	}))
	server.Config.ConnState = func(conn net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- conn.RemoteAddr().String()
		}
	}
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), limits())
	active, err := c.Get(server.URL + "/hold")
	if err != nil {
		t.Fatal(err)
	}
	defer active.Body.Close()
	idle, err := c.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, idle.Body); err != nil {
		idle.Body.Close()
		t.Fatal(err)
	}
	idle.Body.Close()
	c.CloseIdleConnections()
	select {
	case peer := <-closed:
		if peer != idle.Header.Get("Peer") {
			t.Fatalf("wrong connection closed: %s", peer)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("idle connection stayed open")
	}
	close(release)
	if body, err := io.ReadAll(active.Body); err != nil || string(body) != "ok" {
		t.Fatalf("active request interrupted: %q, %v", body, err)
	}
}

func TestConcurrentRequests(t *testing.T) {
	both := make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}))
	server.StartTLS()
	c := newClient(t, parseURL(t, server.URL), trust(server), limits())
	ctx, cancel := context.WithTimeout(t.Context(), c.Timeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, send := range []func(*http.Request) (*http.Response, error){c.Do, c.Transport.RoundTrip} {
		wg.Go(func() {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, strings.NewReader("payload"))
			if err != nil {
				t.Error(err)
				return
			}
			resp, err := send(req)
			if err != nil {
				t.Error(err)
				return
			}
			resp.Body.Close()
			if req.GetBody == nil || resp.StatusCode != http.StatusNoContent {
				t.Errorf("GetBody retained %t, status %d", req.GetBody != nil, resp.StatusCode)
			}
		})
	}
	wg.Wait()
}
