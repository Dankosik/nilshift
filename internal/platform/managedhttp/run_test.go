package managedhttp_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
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
	if failure, ok := errors.AsType[*proc.StartupError](err); !ok || !errors.Is(failure.Primary, rejected) || !errors.Is(failure.Cleanup, proc.ErrCleanup) || !closed {
		t.Fatalf("startup: err=%v closed=%v", err, closed)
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
