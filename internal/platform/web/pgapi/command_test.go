package pgapi_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
)

func TestFailureClassification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		err       error
		wantPhase string
		wantCause string
	}{
		{"shutdown_drain_timeout", web.ErrDrainTimeout, "shutdown", "http_drain_timeout"},
		{"shutdown_drain_precedence", errors.Join(web.ErrServe, web.ErrDrainTimeout, proc.ErrCleanupTimeout), "shutdown", "http_drain_timeout"},
		{"serve_error", web.ErrServe, "serve", "serve_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			phase, cause := pgapi.Failure(tc.err)
			if phase != tc.wantPhase || cause != tc.wantCause {
				t.Fatalf("Failure(%v) = (%q, %q), want (%q, %q)", tc.err, phase, cause, tc.wantPhase, tc.wantCause)
			}
		})
	}
}

func TestMainConfigFile(t *testing.T) {
	if mode := os.Getenv("PGAPI_TEST_MODE"); mode != "" {
		os.Args = []string{"orders"}
		if override := os.Getenv("PGAPI_TEST_OVERRIDE"); override != "" {
			os.Args = append(os.Args, "-f", override)
		}
		profile := pgapi.Profile{
			Owner:          "orders",
			ServiceName:    "orders-api",
			ConfigFile:     os.Getenv("PGAPI_TEST_CONFIG"),
			StartupTimeout: time.Second,
			Role:           pgapi.App,
		}
		switch mode {
		case "https":
			pgapi.MainPublicHTTPS(profile, func(*http.ServeMux, *pgxpool.Pool, pgapi.Config, *proc.Scope) (postgres.Checks, error) {
				t.Fatal("reached mount with invalid config")
				return postgres.Checks{}, nil
			})
		case "local":
			pgapi.MainLocal(profile, func(*http.ServeMux, *pgxpool.Pool, pgapi.LocalConfig, *proc.Scope) (postgres.Checks, error) {
				t.Fatal("reached mount with invalid config")
				return postgres.Checks{}, nil
			})
		}
		return
	}

	dir := t.TempDir()
	httpsFile := filepath.Join(dir, "https.yaml")
	if err := os.WriteFile(httpsFile, []byte("ListenOn: 127.0.0.1:8443\nTimeoutMillis: 1000\nShutdownWaitMillis: 5000\nMaxBytes: 4096\nMaxConcurrent: 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	localFile := filepath.Join(dir, "local.yaml")
	if err := os.WriteFile(localFile, []byte("Profile: local\nListenOn: 127.0.0.1:8080\nTimeoutMillis: 1000\nMaxBytes: 4096\nMaxConcurrent: 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	overrideFile := filepath.Join(dir, "override.yaml")
	if err := os.WriteFile(overrideFile, []byte("Profile: local\nListenOn: 127.0.0.1:8080\nTimeoutMillis: 0\nMaxBytes: 4096\nMaxConcurrent: 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, mode, cfg, override, want string
	}{
		{"https_default_file", "https", httpsFile, "", "orders phase=startup outcome=failed cause=configuration_invalid component=http field=CertFile reason=unreadable"},
		{"local_default_file", "local", localFile, "", "orders phase=startup outcome=failed cause=configuration_invalid component=postgres field=Database reason=conflict"},
		{"local_flag_override", "local", localFile, overrideFile, "orders phase=startup outcome=failed cause=configuration_invalid component=server field=TimeoutMillis reason=conflict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainConfigFile$")
			cmd.Env = append(os.Environ(),
				"PGAPI_TEST_MODE="+tc.mode,
				"PGAPI_TEST_CONFIG="+tc.cfg,
				"PGAPI_TEST_OVERRIDE="+tc.override,
			)
			out, err := cmd.CombinedOutput()
			exit, ok := errors.AsType[*exec.ExitError](err)
			if !ok || exit.ExitCode() != 1 || !strings.Contains(string(out), tc.want) {
				t.Fatalf("%s: err=%v out=%q want=%q", tc.name, err, out, tc.want)
			}
		})
	}
}
