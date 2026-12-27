package workerhttp_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/internal/platform/workerhttp"
)

func TestLocalDiagnostics(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := workerhttp.RunLocal(ctx, nil, func(_ context.Context, bindDiagnostics worker.BeforeIntake) error {
		if bindDiagnostics != nil {
			t.Fatal("omitted diagnostics installed a listener")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	cfg := service.LocalConfig{Profile: "local", ListenOn: "0.0.0.0:9000", MaxBytes: 4096, TimeoutMillis: 500, MaxConcurrent: 4}
	if err := workerhttp.RunLocal(ctx, &cfg, func(context.Context, worker.BeforeIntake) error {
		t.Fatal("invalid diagnostics admitted work")
		return nil
	}); !errors.Is(err, worker.ErrConfig) {
		t.Fatalf("public plaintext listener: %v", err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ListenOn = listener.Addr().String()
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
	err = workerhttp.RunLocal(ctx, &cfg, func(life context.Context, bindDiagnostics worker.BeforeIntake) error {
		r := worker.NewReadiness(life)
		defer r.Close()
		startup, stop := context.WithCancel(life)
		err := bindDiagnostics(startup, r.Ready)
		stop()
		if err != nil {
			return err
		}
		probe("/livez", 200)
		probe("/readyz", 503)
		r.Start(func(context.Context) bool { return true })
		probe("/readyz", 200)
		cancel()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
