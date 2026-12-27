package bearerapi_test

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestFailedAssemblyReleasesResources(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := bearerapi.Options{Owner: "orders", ServiceName: "orders-api", Scope: "orders.read", StartupTimeout: time.Second}
	cfg := bearerapi.Config{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 2000, ShutdownWaitMillis: 5000, Postgres: fix.Config("orders", "orders_app")}
	dir := peertest.WriteStandardPKI(t, time.Now())
	cfg.TLS.CertFile, cfg.TLS.KeyFile = dir+"/server.pem", dir+"/server.key"
	cfg.Identity.ClientID, cfg.Identity.Audience = "orders-web", "orders-api"
	issuer := bearertest.NewIssuer(t)
	cfg.Identity.CAFile, cfg.Identity.Issuer = dir+"/issuer.pem", issuer.URL
	if err := os.WriteFile(cfg.Identity.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: issuer.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*bearerapi.Options){
		"missing_scope":   func(o *bearerapi.Options) { o.Scope = "" },
		"ambiguous_scope": func(o *bearerapi.Options) { o.PerRouteScopes = true },
		"scope":           func(o *bearerapi.Options) { o.Scope = "orders.read orders.write" },
		"service":         func(o *bearerapi.Options) { o.ServiceName = "invalid name" },
		"timeout":         func(o *bearerapi.Options) { o.StartupTimeout = 0 },
		"zero_profile":    func(o *bearerapi.Options) { o.Writes = []postgres.WriteBudget{{}} },
		"second_write": func(o *bearerapi.Options) {
			long := postgres.DefaultWriteBudget()
			long.MinimumRequest = 2 * time.Second
			o.Writes = []postgres.WriteBudget{postgres.DefaultWriteBudget(), long}
		},
	} {
		t.Run(name, func(t *testing.T) {
			invalid := opts
			mutate(&invalid)
			err := bearerapi.Run(t.Context(), invalid, cfg, func(*http.ServeMux, *pgxpool.Pool, bearerapi.Config, *proc.Scope) (bearerapi.Checks, error) {
				t.Fatal("invalid options reached mount")
				return bearerapi.Checks{}, nil
			})
			if !errors.Is(err, bearerapi.ErrConfig) {
				t.Fatalf("invalid options: %v", err)
			}
			var want string
			switch name {
			case "zero_profile":
				want = "configuration_invalid component=write field=AcquireTimeout reason=out_of_range"
			case "second_write":
				want = "configuration_invalid component=api field=TimeoutMillis reason=conflict"
			}
			if want != "" {
				if _, cause := bearerapi.Failure(err); cause != want {
					t.Fatalf("startup cause = %q, want %q", cause, want)
				}
			}
		})
	}
	for _, failure := range []string{"mount", "missing_schema", "missing_access", "extra", "panic"} {
		t.Run(failure, func(t *testing.T) {
			var closes, probes int
			failed := errors.New("assembly refused")
			var saved *proc.Scope
			err := bearerapi.Run(t.Context(), opts, cfg, func(mux *http.ServeMux, pool *pgxpool.Pool, _ bearerapi.Config, extra *proc.Scope) (bearerapi.Checks, error) {
				saved = extra
				if err := extra.OnClose(func(context.Context) error {
					closes++
					if postgrestest.IsClosedPool(t.Context(), pool) {
						t.Error("early close")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := extra.Require(func(context.Context) error { probes++; return failed }); err != nil {
					t.Fatal(err)
				}
				accepted := func(context.Context) error { return nil }
				checks := bearerapi.Checks{Schema: accepted, Access: accepted}
				switch failure {
				case "panic":
					mux.Handle("GET /private-canary", http.NotFoundHandler())
					mux.Handle("GET /private-canary", http.NotFoundHandler())
				case "mount":
					return checks, failed
				case "missing_schema":
					checks.Schema = nil
				case "missing_access":
					checks.Access = nil
				}
				return checks, nil
			})
			if err == nil || closes != 1 {
				t.Fatalf("startup returned %v, released %d times", err, closes)
			}
			if failure == "panic" && !errors.Is(err, proc.ErrAssembly) {
				t.Fatalf("panic not converted to startup failure: %v", err)
			}
			if !errors.Is(saved.OnDrain(func(context.Context) error { return nil }), proc.ErrRegistration) {
				t.Fatal("failed mount accepted a new user")
			}
			if failure == "extra" {
				if probes != 1 || !errors.Is(err, failed) {
					t.Fatalf("extra probes=%d err=%v", probes, err)
				}
			} else if probes != 0 {
				t.Fatal("checked resources with incomplete assembly")
			}
		})
	}
}
