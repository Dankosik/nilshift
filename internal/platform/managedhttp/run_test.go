package managedhttp_test

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type settings struct{ managedhttp.Config }

func (settings) Validate() error { return nil }

func TestProfileValidationAndPartialStartup(t *testing.T) {
	c := settings{
		Profile: "local", ListenOn: "0.0.0.0:1234", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mounted, closed := false, false
	rejected := errors.New("route conflict")
	mount := func(_ *http.ServeMux, _ settings, life *proc.Scope) error {
		mounted = true
		if err := life.OnClose(func(ctx context.Context) error { closed = true; return errors.Join(ctx.Err(), errors.New("release")) }); err != nil {
			return err
		}
		cancel()
		return rejected
	}
	if err := managedhttp.RunLocal(t.Context(), "schedule", c, mount); !errors.Is(err, configerr.ErrInvalid) || mounted {
		t.Fatalf("public bind: err=%v mounted=%v", err, mounted)
	}
	c.ListenOn = "127.0.0.1:1234"
	err := managedhttp.RunLocal(ctx, "schedule", c, mount)
	if failure, ok := errors.AsType[*proc.StartupError](err); !ok || !errors.Is(failure.Primary, rejected) || !errors.Is(failure.Primary, context.Canceled) || !errors.Is(failure.Cleanup, proc.ErrCleanup) || !closed {
		t.Fatalf("startup: err=%v closed=%v", err, closed)
	}
}

func TestLocalFlushesMetricsAfterReleasingClients(t *testing.T) {
	oteltest.IsolateGlobals(t)
	var closed, flushed atomic.Bool
	collector := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" && closed.Load() {
			flushed.Store(true)
		}
		w.WriteHeader(http.StatusOK)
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
	if !errors.Is(err, refused) || !flushed.Load() {
		t.Fatalf("startup = %v, metrics flushed after close = %v", err, flushed.Load())
	}
}

func TestHTTPSRequiresLocalMaterialBeforeMount(t *testing.T) {
	opts := managedhttp.Options{
		ServiceName: "schedule", StartupTimeout: time.Second,
		Server: service.Server{ListenOn: "127.0.0.1:1234", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 5000},
	}
	err := managedhttp.RunHTTPS(t.Context(), opts, func(context.Context, *http.ServeMux, *proc.Scope) (func(http.Handler) http.Handler, func(context.Context) bool, error) {
		t.Error("mounted before TLS")
		return nil, nil, nil
	})
	if !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("missing TLS: %v", err)
	}
}
