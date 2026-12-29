package web

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func writeTestCertPair(t *testing.T, dir, name string, notBefore, notAfter time.Time, eku []x509.ExtKeyUsage) (TLS, *x509.CertPool) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           eku,
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	certPath := filepath.Join(dir, name+".crt")
	keyPath := filepath.Join(dir, name+".key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certPEM) {
		t.Fatal("failed to parse self-signed cert")
	}
	return TLS{CertFile: certPath, KeyFile: keyPath}, roots
}

func TestCanceledBoundListener(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan error, 1)
	go func() { done <- (&Server{}).serveBound(ctx, &http.Server{}, listener, time.Second, nil) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("startup cancellation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled startup waited for a future shutdown signal")
	}
	replacement, err := net.Listen("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal("canceled startup retained the listener")
	}
	replacement.Close()
}

func TestHTTPSShutdownMinimum(t *testing.T) {
	for _, tc := range []struct {
		timeout, minimum     int64
		configured, required string
	}{
		{1000, 4550, "4549ms", "4550ms"},
		{5000, 7050, "7049ms", "7050ms"},
	} {
		c := service.Server{
			ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 1,
			TimeoutMillis: tc.timeout, ShutdownWaitMillis: tc.minimum - 1,
		}
		if err := ValidateHTTPS(c); !errors.Is(err, ErrConfig) || strings.Contains(err.Error(), tc.configured) || !strings.Contains(err.Error(), tc.required) {
			t.Errorf("timeout %dms: want only the required minimum %s, got %v", tc.timeout, tc.required, err)
		}
		c.ShutdownWaitMillis = tc.minimum
		if err := ValidateHTTPS(c); err != nil {
			t.Errorf("minimum %s rejected: %v", tc.required, err)
		}
	}
}

func TestLocalShutdownMinimum(t *testing.T) {
	for _, tc := range []struct{ request, minimum int64 }{{100, 2650}, {1600, 3650}, {2000, 4050}} {
		c := LocalServer(service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: tc.request, MaxConcurrent: 1, MaxBytes: 256})
		if c.ShutdownWaitMillis < tc.minimum || c.ShutdownWaitMillis > 4050 {
			t.Errorf("local timeout %d, shutdown %d", tc.request, c.ShutdownWaitMillis)
		}
		c.ShutdownWaitMillis = tc.minimum
		if _, err := New(c, http.NewServeMux()); err != nil {
			t.Error(err)
		}
		c.ShutdownWaitMillis--
		if _, err := New(c, http.NewServeMux()); !errors.Is(err, ErrConfig) {
			t.Errorf("request %d: %v", tc.request, err)
		}
	}
}

func TestPreparedTLSUsesLoadedCertificate(t *testing.T) {
	files, _ := writeTestCertPair(t, t.TempDir(), "loaded", time.Now().Add(-time.Hour), time.Now().Add(time.Hour), nil)
	option, err := PrepareTLS(files)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(files.KeyFile); err != nil {
		t.Fatal(err)
	}
	s, err := New(service.Server{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 1, MaxBytes: 256, ShutdownWaitMillis: 5000}, http.NewServeMux(), option)
	if err != nil || s.httpServer().TLSConfig == nil {
		t.Fatalf("prepared TLS: %v", err)
	}
}

func TestShutdownBudget(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  service.Server
		want time.Duration
	}{
		{"min_https", service.Server{TimeoutMillis: 1000, ShutdownWaitMillis: 4550}, 2550 * time.Millisecond},
		{"shipped_https", service.Server{TimeoutMillis: 2000, ShutdownWaitMillis: 5000}, 3000 * time.Millisecond},
		{"long_timeout_https", service.Server{TimeoutMillis: 5000, ShutdownWaitMillis: 7050}, 5050 * time.Millisecond},
		{"local_1s", service.Server{TimeoutMillis: 1000, ShutdownWaitMillis: 4000}, 2000 * time.Millisecond},
		{"local_2s", service.Server{TimeoutMillis: 2000, ShutdownWaitMillis: 4000}, 2000 * time.Millisecond},
		{"bounded_large_wait", service.Server{TimeoutMillis: 1000, ShutdownWaitMillis: 60000}, 2550 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := shutdownBudget(tc.cfg); got != tc.want {
				t.Fatalf("shutdownBudget(%+v) = %v, want %v", tc.cfg, got, tc.want)
			}
		})
	}
}

type idleListener chan struct{}

func (idleListener) Addr() net.Addr { return &net.TCPAddr{} }

func (l idleListener) Accept() (net.Conn, error) {
	<-l
	return nil, net.ErrClosed
}

func (l idleListener) Close() error {
	select {
	case <-l:
		return net.ErrClosed
	default:
		close(l)
		return nil
	}
}

func TestWithdrawalIncludesStoppingCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		server := &http.Server{BaseContext: func(net.Listener) context.Context {
			stop()
			return t.Context()
		}}
		s := &Server{config: service.Server{ShutdownWaitMillis: 4000}, shutdownDelay: time.Second}
		start := time.Now()
		err := s.serveBound(ctx, server, make(idleListener), 2*time.Second, func(deadline time.Time) {
			<-time.After(time.Until(deadline.Add(-200 * time.Millisecond)))
		})
		if err != nil || time.Since(start) != 3800*time.Millisecond {
			t.Fatalf("idle shutdown finished after %v: %v", time.Since(start), err)
		}
	})
}

func TestShutdownServerBoundsStuckHandler(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})

	srv := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-release
	}))
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(release)
	client := srv.Client()

	wg.Go(func() {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, http.NoBody)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	})
	<-entered

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	err := shutdownServer(canceled, srv.Config, 50*time.Millisecond)
	elapsed := time.Since(start)
	if !errors.Is(err, ErrServe) || !errors.Is(err, ErrDrainTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdownServer got %v, want a serve failure with a drain deadline", err)
	}
	if elapsed > time.Second {
		t.Fatalf("shutdownServer took %v, expected bounded exit", elapsed)
	}
}

func TestProtectedTLSAndTransportLogBoundaries(t *testing.T) {
	now := time.Now()
	files, roots := writeTestCertPair(t, t.TempDir(), "server", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	prepared, err := PrepareTLS(files)
	if err != nil {
		t.Fatal(err)
	}
	logs := oteltest.CaptureLogs(t)

	srv, err := NewWithAuth(t.Context(), service.Server{
		ListenOn:           "127.0.0.1:8443",
		TimeoutMillis:      1000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      2,
	}, http.NewServeMux(),
		func(next http.Handler) http.Handler { return next },
		func(context.Context) bool { return true },
		prepared,
	)
	if err != nil {
		t.Fatal(err)
	}

	httpSrv := srv.httpServer()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveErr := httpSrv.ServeTLS(ln, "", "")
		ln.Close()
		serveDone <- serveErr
	}()
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		if err := <-serveDone; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})

	addr := ln.Addr().String()
	dial := func(t *testing.T) net.Conn {
		t.Helper()
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
			conn.Close()
			t.Fatal(err)
		}
		return conn
	}

	t.Run("tls_1_2_refused", func(t *testing.T) {
		conn := tls.Client(dial(t), &tls.Config{
			RootCAs:    roots,
			MaxVersion: tls.VersionTLS12,
			ServerName: "localhost",
		})
		defer conn.Close()
		if err := conn.Handshake(); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("expected TLS 1.2 rejection, got %v", err)
		}
	})

	t.Run("tls_1_3_alpn_http1_1_only", func(t *testing.T) {
		conn := tls.Client(dial(t), &tls.Config{
			RootCAs:    roots,
			MinVersion: tls.VersionTLS13,
			NextProtos: []string{"h2", "http/1.1"},
			ServerName: "localhost",
		})
		defer conn.Close()
		if err := conn.Handshake(); err != nil {
			t.Fatalf("TLS 1.3 handshake failed: %v", err)
		}
		state := conn.ConnectionState()
		if state.Version != tls.VersionTLS13 || state.NegotiatedProtocol != "http/1.1" {
			t.Fatalf("negotiated version=%x proto=%q, want TLS 1.3 + http/1.1", state.Version, state.NegotiatedProtocol)
		}
		if _, err := conn.Write([]byte("GET /livez HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /livez over TLS 1.3 got %d, want 200", resp.StatusCode)
		}
	})

	t.Run("plaintext_http_returns_400_and_transport_errors_redacted", func(t *testing.T) {
		const secretCanary = "SECRET_TRANSPORT_CANARY_991"
		raw := dial(t)
		defer raw.Close()
		if _, err := raw.Write([]byte("GET /livez HTTP/1.1\r\nHost: " + secretCanary + "\r\n\r\n")); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(raw), &http.Request{Method: http.MethodGet})
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("plaintext HTTP to TLS listener got %d, want 400", resp.StatusCode)
		}

		httpSrv.ErrorLog.Printf("tls handshake failure for %s", secretCanary)
		shutCtx, shutCancel := context.WithTimeout(t.Context(), time.Second)
		defer shutCancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			t.Fatal(err)
		}
		out := logs.String()
		if !strings.Contains(out, `"msg":"http_transport_error"`) {
			t.Fatalf("missing redacted http_transport_error log: %s", out)
		}
		for _, forbidden := range []string{secretCanary, "TLS handshake error", "protocol version", "127.0.0.1"} {
			if strings.Contains(out, forbidden) {
				t.Fatalf("transport log leaked %q: %s", forbidden, out)
			}
		}
	})
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func waitHTTPReady(t *testing.T, client *http.Client, addr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+"/readyz", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("server at %s did not become ready: %v", addr, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestServePreCanceledDoesNotOpenPort(t *testing.T) {
	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	srv, err := New(service.LocalConfig{
		Profile: "local", ListenOn: occupied.Addr().String(),
		TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
	}.Server(), http.NewServeMux())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := srv.Serve(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Serve(canceled) = %v, want context.Canceled", err)
	}
}

type stopAfterSnapshot struct {
	context.Context
	stop func()
}

func (c stopAfterSnapshot) Err() error {
	err := c.Context.Err()
	c.stop()
	return err
}

func TestNoAdmissionWhenLastSlotOpensDuringDrain(t *testing.T) {
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s, err := New(service.LocalConfig{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 256, MaxConcurrent: 1,
	}.Server(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/first" {
			close(entered)
			<-release
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(done)
		s.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/first", http.NoBody))
	}()
	select {
	case <-entered:
	case <-done:
		t.Fatal("first request failed to enter handler")
	}
	ctx, cancel := context.WithCancel(t.Context())
	stop := sync.OnceFunc(func() {
		cancel()
		close(release)
		<-done
	})
	defer stop()
	var lifetime context.Context = stopAfterSnapshot{ctx, stop}
	s.serveCtx.Store(&lifetime)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/second", http.NoBody))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("admitted while full or draining: %d", w.Code)
	}
}

func TestServeGracefulDrainAndIndependentInstances(t *testing.T) {
	oteltest.SetLogOutput(t, io.Discard)

	addrA := freeLocalAddr(t)
	addrB := freeLocalAddr(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	muxA := http.NewServeMux()
	muxA.HandleFunc("GET /work", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("hold") == "1" {
			close(entered)
			<-release
		}
		w.WriteHeader(http.StatusOK)
	})
	srvA, err := New(service.LocalConfig{
		Profile: "local", ListenOn: addrA,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4,
	}.Server(), muxA)
	if err != nil {
		t.Fatal(err)
	}
	srvA.shutdownDelay = 200 * time.Millisecond

	muxB := http.NewServeMux()
	muxB.HandleFunc("GET /work", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	srvB, err := New(service.LocalConfig{
		Profile: "local", ListenOn: addrB,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4,
	}.Server(), muxB)
	if err != nil {
		t.Fatal(err)
	}
	srvB.shutdownDelay = 0

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()

	doneA := make(chan error, 1)
	doneB := make(chan error, 1)
	stopping := make(chan time.Time, 1)
	go func() { doneA <- srvA.ServeManaged(ctxA, func(deadline time.Time) { stopping <- deadline }) }()
	go func() { doneB <- srvB.Serve(ctxB) }()

	client := &http.Client{Timeout: 2 * time.Second}
	waitHTTPReady(t, client, addrA)
	waitHTTPReady(t, client, addrB)

	inFlightStatus := make(chan int, 1)
	go func() {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addrA+"/work?hold=1", http.NoBody)
		if err != nil {
			inFlightStatus <- 0
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			inFlightStatus <- -1
			return
		}
		_ = resp.Body.Close()
		inFlightStatus <- resp.StatusCode
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight request did not reach srvA")
	}

	cancelA()
	select {
	case deadline := <-stopping:
		if remaining := time.Until(deadline); remaining < 3*time.Second || remaining > 4050*time.Millisecond {
			t.Fatalf("remaining %v", remaining)
		}
	case <-time.After(time.Second):
		t.Fatal("no stop signal with handler in flight")
	}

	getStatus := func(url string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", url, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	if got := getStatus("http://" + addrA + "/livez"); got != http.StatusOK {
		t.Fatalf("draining srvA /livez = %d, want 200", got)
	}
	if got := getStatus("http://" + addrA + "/readyz"); got != http.StatusServiceUnavailable {
		t.Fatalf("draining srvA /readyz = %d, want 503", got)
	}
	if got := getStatus("http://" + addrA + "/work"); got != http.StatusServiceUnavailable {
		t.Fatalf("draining srvA /work = %d, want 503", got)
	}
	if got := getStatus("http://" + addrB + "/readyz"); got != http.StatusOK {
		t.Fatalf("independent srvB /readyz = %d while srvA draining, want 200", got)
	}
	if got := getStatus("http://" + addrB + "/work"); got != http.StatusOK {
		t.Fatalf("independent srvB /work = %d while srvA draining, want 200", got)
	}

	unblock()
	select {
	case code := <-inFlightStatus:
		if code != http.StatusOK {
			t.Fatalf("in-flight request on srvA got status %d, want 200", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight request on srvA did not finish")
	}

	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("srvA.Serve(ctxA) = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("srvA did not exit after cancelA")
	}

	if got := getStatus("http://" + addrB + "/work"); got != http.StatusOK {
		t.Fatalf("independent srvB /work = %d after srvA exited, want 200", got)
	}

	cancelB()
	select {
	case err := <-doneB:
		if err != nil {
			t.Fatalf("srvB.Serve(ctxB) = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("srvB did not exit after cancelB")
	}
}

func TestListenerFailureStopsWorker(t *testing.T) {
	cfg := service.LocalConfig{Profile: "local", ListenOn: freeLocalAddr(t), TimeoutMillis: 1000, MaxBytes: 256, MaxConcurrent: 1}
	srv, err := New(LocalServer(cfg), http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	life, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	listener, done, err := srv.Start(life, t.Context(), stop)
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrServe) || !errors.Is(err, net.ErrClosed) || err.Error() != "serve_failed" || !errors.Is(context.Cause(life), ErrServe) {
			t.Fatalf("listener failure: server=%v worker=%v", err, context.Cause(life))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server waited for cancellation after listener failure")
	}
}

func TestServeBoundReturnsErrServeOnStuckHandler(t *testing.T) {
	t.Run("canceled", func(t *testing.T) { testStuckHandler(t, false) })
	t.Run("listener_failed", func(t *testing.T) { testStuckHandler(t, true) })
}

func testStuckHandler(t *testing.T, closeListener bool) {
	oteltest.SetLogOutput(t, io.Discard)

	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	httpSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(entered)
			<-release
			w.WriteHeader(http.StatusOK)
		}),
		ReadHeaderTimeout: time.Second,
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	srv := &Server{config: service.Server{ShutdownWaitMillis: (2 * CleanupTimeout).Milliseconds()}}
	go func() { done <- srv.serveBound(ctx, httpSrv, ln, 50*time.Millisecond, nil) }()

	var reqWG sync.WaitGroup
	t.Cleanup(func() {
		unblock()
		reqWG.Wait()
	})
	reqWG.Go(func() {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+"/", http.NoBody)
		if err != nil {
			return
		}
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	})

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("stuck request did not enter handler")
	}

	if closeListener {
		if err := ln.Close(); err != nil {
			t.Fatal(err)
		}
	} else {
		cancel()
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrServe) || !errors.Is(err, context.DeadlineExceeded) ||
			!errors.Is(err, ErrDrainTimeout) || errors.Is(err, net.ErrClosed) != closeListener {
			t.Fatalf("stuck handler shutdown lost failure classification: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serveBound did not bound stuck handler shutdown")
	}
}

func TestServeLogsProcessRuntimeOnlyAfterBind(t *testing.T) {
	logs := oteltest.CaptureLogs(t)

	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	badSrv, err := New(service.Server{
		ListenOn:           occupied.Addr().String(),
		TimeoutMillis:      1000,
		ShutdownWaitMillis: 4000,
		MaxBytes:           1024,
		MaxConcurrent:      2,
	}, http.NewServeMux())
	if err != nil {
		t.Fatal(err)
	}
	if err := badSrv.Serve(t.Context()); !errors.Is(err, ErrListen) || !errors.Is(err, syscall.EADDRINUSE) || err.Error() != "listen_failed" {
		t.Fatalf("Serve(occupied) = %v, want ErrListen", err)
	}
	if strings.Contains(logs.String(), `"process_runtime"`) {
		t.Fatalf("failed bind emitted process_runtime log: %s", logs.String())
	}

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	srv, err := New(service.Server{
		ListenOn:           addr,
		TimeoutMillis:      1000,
		ShutdownWaitMillis: 4000,
		MaxBytes:           1024,
		MaxConcurrent:      2,
	}, http.NewServeMux())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), `"process_runtime"`) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Serve() = %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, `"msg":"process_runtime"`) || !strings.Contains(out, `"role":"http"`) {
		t.Fatalf("missing process_runtime http log: %s", out)
	}
}
