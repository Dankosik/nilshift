package managedhttp_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/managedhttp"
)

type settings struct {
	managedhttp.Config
	Limit int
}

func (s *settings) Validate() error {
	if s.Limit < 1 {
		return configerr.New("schedule").Field("Limit", configerr.OutOfRange)
	}
	return nil
}

type httpsProductConfig struct {
	managedhttp.HTTPSConfig
	Path string
}

func (c httpsProductConfig) Validate() error {
	if !strings.HasPrefix(c.Path, "/") {
		return configerr.New("catalog").Field("Path", configerr.Invalid)
	}
	return nil
}

func newTLSClient(t *testing.T, caFile string) *http.Client {
	t.Helper()
	roots, err := tlsroots.LoadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13,
	}}}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func TestConfigValidation(t *testing.T) {
	t.Parallel()

	validLocal := managedhttp.Config{
		Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		Telemetry: &telemetry.Config{Enabled: true, Endpoint: "127.0.0.1:4318", CAFile: "collector.pem", SampleRatio: 1},
	}
	if err := validLocal.Validate(); err != nil {
		t.Fatalf("valid Config rejected: %v", err)
	}
	badLocalBind := validLocal
	badLocalBind.ListenOn = "0.0.0.0:1234"
	if d, ok := configerr.Details(badLocalBind.Validate()); !ok || d.Field != "ListenOn" {
		t.Fatalf("invalid Config bind: %+v", d)
	}
	badLocalTel := validLocal
	badLocalTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := badLocalTel.Validate(); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("invalid Config telemetry = %v, want telemetry.ErrConfig", err)
	}

	validHTTPS := managedhttp.HTTPSConfig{
		ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 2,
	}
	if err := validHTTPS.Validate(); err != nil {
		t.Fatalf("valid HTTPSConfig rejected: %v", err)
	}

	badShutdown := validHTTPS
	badShutdown.ShutdownWaitMillis = 4500
	if d, ok := configerr.Details(badShutdown.Validate()); !ok || d.Field != "ShutdownWaitMillis" {
		t.Fatalf("invalid HTTPSConfig shutdown: %+v", d)
	}

	badTel := validHTTPS
	badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := badTel.Validate(); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("invalid HTTPSConfig telemetry = %v, want telemetry.ErrConfig", err)
	}
}

func TestRunLocalValidationAndPartialStartup(t *testing.T) {
	t.Parallel()

	valid := settings{
		Limit:   1,
		Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
	}

	t.Run("nil_mount_before_config_validation", func(t *testing.T) {
		t.Parallel()
		if err := managedhttp.RunLocal[settings](t.Context(), "schedule", settings{}, nil); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("RunLocal nil mount = %v, want ErrAssembly", err)
		}
	})

	t.Run("rejects_invalid_configs_before_mount", func(t *testing.T) {
		t.Parallel()
		noMount := func(*http.ServeMux, settings, *proc.Scope) error {
			t.Fatal("invalid config reached mount")
			return nil
		}

		publicBind := valid
		publicBind.ListenOn = "0.0.0.0:1234"
		if err := managedhttp.RunLocal(t.Context(), "schedule", publicBind, noMount); !errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("public bind: err=%v", err)
		}

		badLimit := valid
		badLimit.Limit = 0
		if err := managedhttp.RunLocal(t.Context(), "schedule", badLimit, noMount); !errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("invalid product settings: err=%v", err)
		}

		badTel := valid
		badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
		if err := managedhttp.RunLocal(t.Context(), "schedule", badTel, noMount); !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid telemetry: err=%v", err)
		}
	})

	t.Run("canceled_before_startup", func(t *testing.T) {
		t.Parallel()
		stopped, stop := context.WithCancel(t.Context())
		stop()
		mounted := false
		err := managedhttp.RunLocal(stopped, "schedule", valid, func(*http.ServeMux, settings, *proc.Scope) error {
			mounted = true
			return nil
		})
		if !errors.Is(err, context.Canceled) || mounted {
			t.Fatalf("canceled before startup: err=%v mounted=%v", err, mounted)
		}
	})

	t.Run("partial_startup_unwinds_and_preserves_causes", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		closed := false
		rejected := errors.New("route conflict")
		err := managedhttp.RunLocal(ctx, "schedule", valid, func(_ *http.ServeMux, _ settings, life *proc.Scope) error {
			if err := life.OnClose(func(ctx context.Context) error {
				closed = true
				return errors.Join(ctx.Err(), errors.New("release"))
			}); err != nil {
				return err
			}
			cancel()
			return rejected
		})
		failure, ok := errors.AsType[*proc.StartupError](err)
		if !ok || !errors.Is(failure.Primary, rejected) || !errors.Is(failure.Primary, context.Canceled) {
			t.Fatalf("startup = %v, want route conflict and cancellation", err)
		}
		if !errors.Is(failure.Cleanup, proc.ErrCleanup) || !closed {
			t.Fatalf("startup: err=%v closed=%v", err, closed)
		}
	})
}

func TestRunLocalDefersAccessChecksToReadyz(t *testing.T) {
	t.Parallel()

	addr := freeLoopbackAddr(t)
	cfg := managedhttp.Config{
		Profile: "local", ListenOn: addr, TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
	}
	serveCtx, stopServe := context.WithCancel(t.Context())
	defer stopServe()

	done := make(chan error, 1)
	go func() {
		done <- managedhttp.RunLocal(serveCtx, "schedule", cfg, func(_ *http.ServeMux, _ managedhttp.Config, life *proc.Scope) error {
			return life.Require(func(context.Context) error { return errors.New("peer unavailable") })
		})
	}()

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	reqCtx, cancelReq := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelReq()

	var serveErr error
	var exited bool
	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/livez", http.StatusOK},
		{"/readyz", http.StatusServiceUnavailable},
	} {
		status, err := backoff.Retry(reqCtx, func() (int, error) {
			select {
			case serveErr = <-done:
				exited = true
				return 0, backoff.Permanent(fmt.Errorf("server exited early: %w", serveErr))
			default:
			}
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://"+addr+tc.path, http.NoBody)
			if err != nil {
				return 0, err
			}
			resp, err := client.Do(req)
			if err != nil {
				return 0, err
			}
			defer resp.Body.Close()
			return resp.StatusCode, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)))
		if err != nil || status != tc.status {
			stopServe()
			if !exited {
				serveErr = <-done
			}
			t.Fatalf("%s: status=%d err=%v serveErr=%v, want %d", tc.path, status, err, serveErr, tc.status)
		}
	}

	stopServe()
	if !exited {
		serveErr = <-done
	}
	if serveErr != nil {
		t.Fatalf("RunLocal shutdown = %v", serveErr)
	}
}

func TestLocalFlushesMetricsAfterReleasingClients(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusBadRequest} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			testLocalFlush(t, status)
		})
	}
}

func testLocalFlush(t *testing.T, status int) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	logs := oteltest.CaptureLogs(t)
	var closed, flushed atomic.Bool
	collector := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" && closed.Load() {
			flushed.Store(true)
		}
		w.WriteHeader(status)
	}))
	collector.StartTLS()
	ca := filepath.Join(t.TempDir(), "collector.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: collector.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := managedhttp.Config{
		Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
		Telemetry: &telemetry.Config{Enabled: true, Endpoint: collector.Listener.Addr().String(), CAFile: ca, SampleRatio: 1},
	}
	refused := errors.New("mount refused")
	err := managedhttp.RunLocal(t.Context(), "schedule", cfg, func(_ *http.ServeMux, _ managedhttp.Config, life *proc.Scope) error {
		if err := life.OwnClose(func() { closed.Store(true) }); err != nil {
			return err
		}
		return refused
	})
	if !errors.Is(err, refused) || errors.Is(err, proc.ErrCleanup) || !flushed.Load() {
		t.Fatalf("startup = %v, metrics flushed after close = %v", err, flushed.Load())
	}
	wantWarning := status == http.StatusBadRequest
	if warned := strings.Contains(logs.String(), `"phase":"telemetry_stopped"`); warned != wantWarning {
		t.Fatalf("collector returned %d, shutdown logs = %s", status, logs.String())
	}
}

func TestPublicHTTPS(t *testing.T) {
	if file := os.Getenv("PUBLIC_HTTPS_TEST_FILE"); file != "" {
		os.Args = []string{"catalog"}
		type config struct {
			managedhttp.HTTPSConfig `yaml:",inline"`
			Path                    string `yaml:"Path"`
		}
		managedhttp.MainPublicHTTPS("catalog", file, time.Second, func(mux *http.ServeMux, c config, life *proc.Scope) error {
			var checks atomic.Int32
			mux.HandleFunc("GET "+c.Path, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
			return life.Require(func(ctx context.Context) error {
				if _, ok := ctx.Deadline(); !ok || checks.Add(1) > 1 {
					return errors.New("unavailable")
				}
				return ctx.Err()
			})
		})
		return
	}
	dir := peertest.WriteStandardPKI(t, time.Now())
	client := newTLSClient(t, filepath.Join(dir, "ca.pem"))
	addr := freeLoopbackAddr(t)
	file := filepath.Join(dir, "catalog.yaml")
	cfg := fmt.Sprintf("ListenOn: %s\nTimeoutMillis: 1000\nShutdownWaitMillis: 5000\nMaxBytes: 4096\nMaxConcurrent: 2\nTLS: {CertFile: server.pem, KeyFile: server.key}\nPath: /catalog\n", addr)
	if err := os.WriteFile(file, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPublicHTTPS$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "PUBLIC_HTTPS_TEST_FILE="+file)
	var output bytes.Buffer
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Signal(os.Interrupt)
		if err := cmd.Wait(); err != nil {
			t.Errorf("HTTPS process: %v %s", err, output.String())
		}
	}()
	for _, tc := range []struct {
		path   string
		status int
	}{{"/catalog", 204}, {"/readyz", 503}, {"/livez", 200}} {
		status, err := backoff.Retry(ctx, func() (int, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+tc.path, http.NoBody)
			if err != nil {
				return 0, err
			}
			resp, err := client.Do(req)
			if err != nil {
				return 0, err
			}
			defer resp.Body.Close()
			return resp.StatusCode, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)))
		if err != nil || status != tc.status {
			t.Fatalf("%s: status=%d err=%v", tc.path, status, err)
		}
	}
}

func TestRunPublicHTTPSValidationAndServing(t *testing.T) {
	t.Parallel()

	httpsCfg := managedhttp.HTTPSConfig{
		ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 2,
	}
	if err := managedhttp.RunPublicHTTPS[managedhttp.HTTPSConfig](t.Context(), "schedule", time.Second, managedhttp.HTTPSConfig{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("RunPublicHTTPS nil mount = %v, want ErrAssembly", err)
	}
	badTel := httpsCfg
	badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := managedhttp.RunPublicHTTPS(t.Context(), "schedule", time.Second, badTel, func(*http.ServeMux, managedhttp.HTTPSConfig, *proc.Scope) error {
		t.Fatal("RunPublicHTTPS mounted with invalid telemetry")
		return nil
	}); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("RunPublicHTTPS invalid telemetry = %v, want telemetry.ErrConfig", err)
	}
	type httpsProduct struct {
		managedhttp.HTTPSConfig
		Limit int
	}
	badProduct := httpsProduct{HTTPSConfig: httpsCfg}
	badProduct.ShutdownWaitMillis = 4500
	if d, ok := configerr.Details(managedhttp.RunPublicHTTPS(t.Context(), "schedule", time.Second, badProduct, func(*http.ServeMux, httpsProduct, *proc.Scope) error {
		t.Fatal("RunPublicHTTPS mounted with invalid shutdown")
		return nil
	})); !ok || d.Field != "ShutdownWaitMillis" {
		t.Fatalf("RunPublicHTTPS invalid shutdown = %+v", d)
	}

	dir := peertest.WriteStandardPKI(t, time.Now())
	client := newTLSClient(t, filepath.Join(dir, "ca.pem"))
	addr := freeLoopbackAddr(t)
	cfg := httpsProductConfig{
		ListenOn: addr, TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 2,
		TLS:  web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
		Path: "missing-slash",
	}
	if d, ok := configerr.Details(managedhttp.RunPublicHTTPS(t.Context(), "catalog", time.Second, cfg, func(*http.ServeMux, httpsProductConfig, *proc.Scope) error {
		t.Fatal("invalid product config reached mount")
		return nil
	})); !ok || d.Component != "catalog" || d.Field != "Path" {
		t.Fatalf("invalid product config = %+v", d)
	}
	cfg.Path = "/items"
	serveCtx, stopServe := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- managedhttp.RunPublicHTTPS(serveCtx, "catalog", time.Second, cfg, func(mux *http.ServeMux, c httpsProductConfig, _ *proc.Scope) error {
			mux.HandleFunc("GET "+c.Path, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
			return nil
		})
	}()
	reqCtx, cancelReq := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelReq()
	var serveErr error
	var served bool
	status, err := backoff.Retry(reqCtx, func() (int, error) {
		select {
		case serveErr = <-done:
			served = true
			return 0, backoff.Permanent(serveErr)
		default:
		}
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "https://"+addr+"/items", http.NoBody)
		if err != nil {
			return 0, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		return resp.StatusCode, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)))
	stopServe()
	if !served {
		serveErr = <-done
	}
	if err != nil || status != http.StatusNoContent || serveErr != nil {
		t.Fatalf("RunPublicHTTPS: status=%d reqErr=%v serveErr=%v", status, err, serveErr)
	}
}

func TestHTTPSRequiresLocalMaterialBeforeMount(t *testing.T) {
	t.Parallel()

	opts := managedhttp.Options{
		ServiceName: "schedule",
		ListenOn:    "127.0.0.1:1234", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 5000,
	}
	if err := managedhttp.RunProtectedHTTPS(t.Context(), opts, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil mount: %v, want ErrAssembly", err)
	}
	err := managedhttp.RunProtectedHTTPS(t.Context(), opts, func(context.Context, *proc.Scope) (managedhttp.Protected, error) {
		t.Error("mounted with zero startup timeout")
		return managedhttp.Protected{}, nil
	})
	if diagnostic, ok := configerr.Diagnostic(err); !ok || diagnostic != "configuration_invalid component=http field=StartupTimeout reason=out_of_range" {
		t.Fatalf("zero startup timeout: %v (%q)", err, diagnostic)
	}
	opts.StartupTimeout = time.Second
	badTel := opts
	badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := managedhttp.RunProtectedHTTPS(t.Context(), badTel, func(context.Context, *proc.Scope) (managedhttp.Protected, error) {
		t.Error("mounted with invalid telemetry before TLS")
		return managedhttp.Protected{}, nil
	}); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("invalid telemetry before TLS: %v, want telemetry.ErrConfig", err)
	}
	err = managedhttp.RunProtectedHTTPS(t.Context(), opts, func(context.Context, *proc.Scope) (managedhttp.Protected, error) {
		t.Error("mounted before TLS")
		return managedhttp.Protected{}, nil
	})
	if !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("missing TLS: %v", err)
	}
	dir := peertest.WriteStandardPKI(t, time.Now())
	opts.TLS.CertFile, opts.TLS.KeyFile = dir+"/server.pem", dir+"/server.key"
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	mux := http.NewServeMux()
	auth := func(h http.Handler) http.Handler { return h }
	unavailable := func(context.Context) bool { return false }
	refused := errors.New("mount refused")
	for _, tc := range []struct {
		name      string
		api       managedhttp.Protected
		err, want error
	}{
		{"mount refused", managedhttp.Protected{}, refused, refused},
		{"missing mux", managedhttp.Protected{Middleware: auth, TrustReady: unavailable}, nil, configerr.ErrAssembly},
		{"missing middleware", managedhttp.Protected{Mux: mux, TrustReady: unavailable}, nil, configerr.ErrAssembly},
		{"nil outer middleware", managedhttp.Protected{Mux: mux, Middleware: auth, OuterMiddleware: func(http.Handler) http.Handler { return nil }, TrustReady: func(context.Context) bool { return true }}, nil, configerr.ErrAssembly},
		{"missing trust", managedhttp.Protected{Mux: mux, Middleware: auth}, nil, configerr.ErrAssembly},
		{"unavailable trust", managedhttp.Protected{Mux: mux, Middleware: auth, TrustReady: unavailable}, nil, web.ErrTrust},
	} {
		err = managedhttp.RunProtectedHTTPS(ctx, opts, func(context.Context, *proc.Scope) (managedhttp.Protected, error) {
			return tc.api, tc.err
		})
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}
