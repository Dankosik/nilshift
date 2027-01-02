package contract_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/probe"
)

func discardLogs(t testing.TB) {
	t.Helper()
	oteltest.SetLogOutput(t, io.Discard)
}

func prepareProtectedTLS(t *testing.T, files web.TLS) web.Option {
	t.Helper()
	option, err := web.PrepareTLS(files)
	if err != nil {
		t.Fatal(err)
	}
	return option
}

type protectedDrainEnv struct {
	listenOn      string
	baseURL       string
	client        *http.Client
	readTok       string
	writeTok      string
	enteredCancel chan struct{}
	canceled      chan struct{}
	clientDone    chan struct{}
	enteredHold   chan struct{}
	releaseHold   chan struct{}
	stopServer    context.CancelFunc
	serveErr      chan error
	stopped       atomic.Bool
}

func startProtectedDrainEnv(t *testing.T) *protectedDrainEnv {
	t.Helper()
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	provider := identitytest.New(t, "web-client", "protected-api", "items.read items.write")
	oidcRoots := x509.NewCertPool()
	oidcRoots.AddCert(provider.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: provider.Issuer, Roots: oidcRoots,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)

	auth, err := bearer.Bearer(trust, identity.Profile{ClientID: "web-client", Audience: "protected-api"}, "items.read")
	if err != nil {
		t.Fatal(err)
	}
	listenOn := address(t)
	srvCfg := service.Server{
		ListenOn: listenOn, TimeoutMillis: 2500, ShutdownWaitMillis: 5500, MaxConcurrent: 1, MaxBytes: 256,
	}
	files := web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")}

	enteredCancel := make(chan struct{})
	canceled := make(chan struct{})
	clientDone := make(chan struct{})
	enteredHold := make(chan struct{})
	releaseHold := make(chan struct{})
	var writes atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/items/{id}", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		web.JSON(w, http.StatusOK, map[string]string{"id": r.PathValue("id"), "sub": caller.Subject})
	})
	mux.HandleFunc("POST /v1/items", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok || !caller.HasScope("items.write") {
			web.Problem(w, http.StatusForbidden)
			return
		}
		type item struct {
			Name string `json:"name"`
		}
		body, ok := web.Decode[item](w, r, srvCfg.MaxBytes)
		if !ok {
			return
		}
		if body.Name == "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		switch body.Name {
		case "cancel":
			close(enteredCancel)
			<-r.Context().Done()
			if errors.Is(r.Context().Err(), context.Canceled) {
				close(canceled)
				<-clientDone
			}
			return
		case "hold":
			close(enteredHold)
			select {
			case <-releaseHold:
			case <-r.Context().Done():
				return
			}
		case "timeout":
			<-r.Context().Done()
			return
		}
		n := writes.Add(1)
		w.Header().Set("Location", "/v1/items/"+body.Name)
		web.JSON(w, http.StatusCreated, map[string]any{"name": body.Name, "writes": n})
	})

	runCtx, stopServer := context.WithCancel(t.Context())
	startup, cancelStartup := context.WithTimeout(runCtx, 3*time.Second)
	s, err := web.NewWithAuth(startup, srvCfg, mux, auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil }, prepareProtectedTLS(t, files))
	cancelStartup()
	if err != nil {
		stopServer()
		t.Fatal(err)
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- s.Serve(runCtx)
	}()

	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid server ca")
	}
	client := &http.Client{
		Timeout:   6 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: "server.test"}},
	}
	t.Cleanup(client.CloseIdleConnections)

	env := &protectedDrainEnv{
		listenOn:      listenOn,
		baseURL:       "https://" + listenOn,
		client:        client,
		readTok:       provider.SignAccess(t, map[string]any{"sub": "reader", "scope": "items.read"}),
		writeTok:      provider.SignAccess(t, map[string]any{"sub": "writer", "scope": "items.read items.write"}),
		enteredCancel: enteredCancel,
		canceled:      canceled,
		clientDone:    clientDone,
		enteredHold:   enteredHold,
		releaseHold:   releaseHold,
		stopServer:    stopServer,
		serveErr:      serveErr,
	}
	t.Cleanup(func() {
		if env.stopped.CompareAndSwap(false, true) {
			stopServer()
			if err := <-serveErr; err != nil {
				t.Error(err)
			}
		}
	})
	env.awaitReady(t, 5*time.Second, "protected server did not become ready")
	return env
}

func (e *protectedDrainEnv) sendReq(ctx context.Context, method, path, tok, contentType, body string) (int, http.Header, []byte, error) {
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.baseURL+path, rdr)
	if err != nil {
		return 0, nil, nil, err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Header, raw, nil
}

func (e *protectedDrainEnv) doReq(t *testing.T, ctx context.Context, method, path, tok, contentType, body string) (int, http.Header, []byte) {
	t.Helper()
	status, hdr, raw, err := e.sendReq(ctx, method, path, tok, contentType, body)
	if err != nil {
		t.Fatal(err)
	}
	return status, hdr, raw
}

func (e *protectedDrainEnv) awaitReady(t *testing.T, timeout time.Duration, failure string) {
	t.Helper()
	readyCtx, cancelReady := context.WithTimeout(t.Context(), timeout)
	defer cancelReady()
	notReady := errors.New("protected server not ready")
	if _, err := backoff.Retry(readyCtx, func() (struct{}, error) {
		select {
		case err := <-e.serveErr:
			e.stopped.Store(true)
			return struct{}{}, backoff.Permanent(errors.Join(errors.New("protected server exited early"), err))
		default:
		}
		code, _, _, err := e.sendReq(readyCtx, http.MethodGet, "/readyz", "", "", "")
		if err != nil {
			return struct{}{}, err
		}
		if code == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, notReady
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("%s: %v", failure, err)
	}
}

func awaitSignal(t *testing.T, ch <-chan struct{}, timeout time.Duration, failure string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(failure)
	}
}

func (e *protectedDrainEnv) verifyAuthAndStatusMatrix(t *testing.T) {
	t.Helper()
	for _, tc := range []struct {
		method, path, tok, ctype, body string
		want                           int
		allow, challenge               string
	}{
		{http.MethodGet, "/v1/items/1", "", "", "", 401, "", "Bearer"},
		{http.MethodGet, "/v1/missing", "", "", "", 401, "", "Bearer"},
		{http.MethodDelete, "/v1/items/1", "", "", "", 401, "", "Bearer"},
		{http.MethodPost, "/v1/items", e.readTok, "application/json", `{"name":"a"}`, 403, "", ""},
		{http.MethodGet, "/v1/missing", e.readTok, "", "", 404, "", ""},
		{http.MethodDelete, "/v1/items/1", e.readTok, "", "", 405, "GET, HEAD", ""},
	} {
		st, h, raw := e.doReq(t, t.Context(), tc.method, tc.path, tc.tok, tc.ctype, tc.body)
		if st != tc.want || h.Get("Cache-Control") != "no-store" || h.Get("Allow") != tc.allow || h.Get("WWW-Authenticate") != tc.challenge || h.Get("Location") != "" {
			t.Fatalf("%s %s: got %d header=%v body=%s, want %d allow=%q challenge=%q", tc.method, tc.path, st, h, raw, tc.want, tc.allow, tc.challenge)
		}
	}

	st, h, raw := e.doReq(t, t.Context(), http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"ok"}`)
	if st != http.StatusCreated || h.Get("Location") != "/v1/items/ok" || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("POST ok after rejections = %d %v %s", st, h, raw)
	}
}

func (e *protectedDrainEnv) verifyClientCancelReleasesSlot(t *testing.T) {
	t.Helper()
	type cancelReply struct {
		code int
		raw  []byte
		err  error
	}
	cancelCtx, cancelReq := context.WithCancel(t.Context())
	cancelDone := make(chan cancelReply, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(e.clientDone)
		code, _, raw, reqErr := e.sendReq(cancelCtx, http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"cancel"}`)
		cancelDone <- cancelReply{code: code, raw: raw, err: reqErr}
	})
	defer func() {
		cancelReq()
		wg.Wait()
	}()

	awaitSignal(t, e.enteredCancel, 3*time.Second, "cancel handler did not enter")
	cancelReq()
	if reply := <-cancelDone; !errors.Is(reply.err, context.Canceled) {
		t.Fatalf("canceled request returned code=%d body=%s err=%v, want context.Canceled", reply.code, reply.raw, reply.err)
	}
	awaitSignal(t, e.canceled, 2*time.Second, "handler did not observe client cancellation")
	e.awaitReady(t, 2*time.Second, "admission slot did not reopen after client cancellation")
}

func (e *protectedDrainEnv) verifyHandlerTimeoutReleasesSlot(t *testing.T) {
	t.Helper()
	st, h, _ := e.doReq(t, t.Context(), http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"timeout"}`)
	if st != http.StatusInternalServerError || h.Get("Cache-Control") != "no-store" || h.Get("Traceparent") == "" {
		t.Fatalf("timed out handler returned %d header=%v, want 500 with no-store and Traceparent", st, h)
	}

	st, _, _ = e.doReq(t, t.Context(), http.MethodGet, "/v1/items/42", e.readTok, "", "")
	if st != http.StatusOK {
		t.Fatalf("slot was not released after cancel/timeout: GET returned %d", st)
	}
}

func (e *protectedDrainEnv) verifySaturationAndGracefulDrain(t *testing.T) {
	t.Helper()
	type holdReply struct {
		code int
		err  error
	}
	holdCtx, cancelHold := context.WithCancel(t.Context())
	holdRes := make(chan holdReply, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		code, _, _, reqErr := e.sendReq(holdCtx, http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"hold"}`)
		holdRes <- holdReply{code: code, err: reqErr}
	})
	defer func() {
		cancelHold()
		wg.Wait()
	}()

	awaitSignal(t, e.enteredHold, 3*time.Second, "hold handler did not enter")

	for _, tc := range []struct {
		method, path, tok string
		want              int
	}{
		{http.MethodGet, "/v1/items/42", e.readTok, http.StatusServiceUnavailable},
		{http.MethodGet, "/v1/missing", "", http.StatusServiceUnavailable},
		{http.MethodDelete, "/v1/items/42", e.readTok, http.StatusServiceUnavailable},
		{http.MethodGet, "/readyz", "", http.StatusServiceUnavailable},
		{http.MethodGet, "/livez", "", http.StatusOK},
	} {
		st, h, raw := e.doReq(t, t.Context(), tc.method, tc.path, tc.tok, "", "")
		if st != tc.want || h.Get("Allow") != "" || h.Get("WWW-Authenticate") != "" || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("saturated %s %s: got %d header=%v body=%s, want %d", tc.method, tc.path, st, h, raw, tc.want)
		}
	}

	e.stopServer()
	probe.WaitClosed(t, e.listenOn, 1500*time.Millisecond)
	close(e.releaseHold)
	if reply := <-holdRes; reply.err != nil || reply.code != http.StatusCreated {
		t.Fatalf("in-flight request during drain returned code=%d err=%v, want 201", reply.code, reply.err)
	}
	select {
	case err := <-e.serveErr:
		e.stopped.Store(true)
		if err != nil {
			t.Fatalf("protected server drain failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("protected server drain timed out")
	}
}

func TestProtectedRealBearerSlotsTimeoutCancelAndDrain(t *testing.T) {
	t.Parallel()
	env := startProtectedDrainEnv(t)
	env.verifyAuthAndStatusMatrix(t)
	env.verifyClientCancelReleasesSlot(t)
	env.verifyHandlerTimeoutReleasesSlot(t)
	env.verifySaturationAndGracefulDrain(t)
}
