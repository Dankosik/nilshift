package workerhttp_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/internal/platform/worker/workerhttp"
)

func TestLocalDiagnosticsReleaseListenerOnWorkerPanic(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := service.LocalConfig{Profile: "local", ListenOn: listener.Addr().String(), MaxBytes: 4096, TimeoutMillis: 500, MaxConcurrent: 4}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if got := recover(); got != "worker panic" {
			t.Fatalf("panic = %v", got)
		}
		next, err := net.Listen("tcp4", cfg.ListenOn)
		if err != nil {
			t.Fatalf("diagnostics listener still bound after worker panic: %v", err)
		}
		if err := next.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	err = workerhttp.RunLocal(t.Context(), &cfg, func(ctx context.Context, bind worker.BeforeIntake) error {
		if err := bind(ctx, func(context.Context) bool { return true }); err != nil {
			return err
		}
		panic("worker panic")
	})
	t.Fatalf("worker returned %v", err)
}

func TestLocalDiagnostics(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	type config struct{ Diagnostics *service.LocalConfig }
	local := workerhttp.Local(func(c config) *service.LocalConfig { return c.Diagnostics })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := workerhttp.Local[config](nil)(ctx, config{}, func(context.Context, worker.BeforeIntake) error {
		t.Fatal("nil config selector admitted work")
		return nil
	}); !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("nil config selector: %v", err)
	}
	if err := workerhttp.RunLocal(ctx, nil, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil run: %v", err)
	}
	if err := workerhttp.RunLocal(ctx, nil, func(_ context.Context, bindDiagnostics worker.BeforeIntake) error {
		if bindDiagnostics != nil {
			t.Fatal("omitted diagnostics installed a listener")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	cfg := service.LocalConfig{Profile: "local", ListenOn: "0.0.0.0:9000", MaxBytes: 4096, TimeoutMillis: 500, MaxConcurrent: 4}
	if err := local(ctx, config{&cfg}, func(context.Context, worker.BeforeIntake) error {
		t.Fatal("invalid diagnostics admitted work")
		return nil
	}); !errors.Is(err, worker.ErrConfig) {
		t.Fatalf("public plaintext listener: %v", err)
	} else if detail, ok := configerr.Details(err); !ok || detail.Field != "ListenOn" || detail.Reason != "invalid" {
		t.Errorf("missing listener diagnostic: %+v", detail)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ListenOn = listener.Addr().String()
	err = workerhttp.RunLocal(ctx, &cfg, func(ctx context.Context, bind worker.BeforeIntake) error {
		firstErr := bind(ctx, func(context.Context) bool { return true })
		if secondErr := bind(ctx, func(context.Context) bool { return true }); !errors.Is(secondErr, configerr.ErrAssembly) {
			t.Errorf("second bind after listen failure = %v, want ErrAssembly", secondErr)
		}
		return firstErr
	})
	if !errors.Is(err, service.ErrListen) || strings.Contains(logs.String(), "listen_failed") {
		t.Errorf("expected a single listen_failed error, got %v and logs %s", err, logs.String())
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	probe := func(path string, want int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+cfg.ListenOn+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if _, err := io.Copy(io.Discard, res.Body); err != nil || res.StatusCode != want {
			t.Fatalf("%s returned %d, %v", path, res.StatusCode, err)
		}
	}
	diagnostics := cfg
	err = local(ctx, config{&diagnostics}, func(life context.Context, bindDiagnostics worker.BeforeIntake) error {
		diagnostics.ListenOn = ""
		r := worker.NewReadiness(life)
		defer r.Close()
		startup, stop := context.WithCancel(life)
		if err := bindDiagnostics(startup, nil); !errors.Is(err, configerr.ErrAssembly) {
			stop()
			return errors.New("nil readiness accepted")
		}
		err := bindDiagnostics(startup, r.Ready)
		if err != nil {
			stop()
			return err
		}
		if err := bindDiagnostics(startup, r.Ready); !errors.Is(err, configerr.ErrAssembly) {
			stop()
			return errors.New("second bind accepted")
		}
		stop()
		probe("/livez", 200)
		probe("/readyz", 503)
		r.Start(func(context.Context) bool { return true })
		probe("/readyz", 200)
		if strings.Contains(logs.String(), "process_runtime") {
			t.Fatal("diagnostics listener emitted a second process startup event")
		}
		cancel()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
