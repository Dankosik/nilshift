package bearerapi_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
)

type commandConfig struct {
	bearerapi.Config `yaml:",inline"`
}

func (*commandConfig) Validate() error {
	_, err := os.Stdout.WriteString("validated\n")
	return err
}

func TestCommandValidatesProductOnceBeforeOpeningPool(t *testing.T) {
	if file := os.Getenv("BEARERAPI_TEST_CONFIG"); file != "" {
		os.Args = []string{"orders", "-f", file}
		bearerapi.Main(bearerapi.Options{Owner: "orders", ServiceName: "orders-api", Scope: "orders.read", StartupTimeout: time.Second},
			func(*pgxpool.Pool, commandConfig, *proc.Scope) (bearerapi.API, error) {
				t.Fatal("mounted without database configuration")
				return bearerapi.API{}, nil
			})
		return
	}
	file := filepath.Join(t.TempDir(), "orders.yaml")
	const config = `ListenOn: 127.0.0.1:8443
TimeoutMillis: 2000
ShutdownWaitMillis: 5000
MaxBytes: 4096
MaxConcurrent: 8
TLS: {CertFile: server.pem, KeyFile: server.key}
Identity: {Issuer: "https://127.0.0.1:9443", CAFile: issuer.pem, ClientID: orders-web, Audience: orders-api}
`
	if err := os.WriteFile(file, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCommandValidatesProductOnceBeforeOpeningPool$")
	cmd.Env = append(os.Environ(), "BEARERAPI_TEST_CONFIG="+file)
	out, err := cmd.CombinedOutput()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 ||
		!strings.HasPrefix(string(out), "validated\norders phase=startup outcome=failed cause=configuration_invalid component=postgres ") {
		t.Fatalf("command returned %v, output %q", err, out)
	}
}

func TestFailedAssemblyReleasesResources(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := bearerapi.Options{Owner: "orders", ServiceName: "orders-api", Scope: "orders.read", StartupTimeout: time.Second}
	cfg := bearerapi.Config{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 2000, ShutdownWaitMillis: 5000, Postgres: fix.Config("orders", "orders_app")}
	dir := peertest.WriteStandardPKI(t, time.Now())
	cfg.TLS.CertFile, cfg.TLS.KeyFile = dir+"/server.pem", dir+"/server.key"
	cfg.Identity.ClientID, cfg.Identity.Audience = "orders-web", "orders-api"
	issuer := bearertest.NewIssuer(t)
	cfg.Identity.TrustSource = issuer.TrustSource(t)
	for name, mutate := range map[string]func(*bearerapi.Options){
		"scope":        func(o *bearerapi.Options) { o.Scope = "orders.read orders.write" },
		"service":      func(o *bearerapi.Options) { o.ServiceName = "invalid name" },
		"timeout":      func(o *bearerapi.Options) { o.StartupTimeout = 0 },
		"zero_profile": func(o *bearerapi.Options) { o.Writes = []postgres.WriteBudget{{}} },
		"second_write": func(o *bearerapi.Options) {
			long := postgres.DefaultWriteBudget()
			long.MinimumRequest = 2 * time.Second
			o.Writes = []postgres.WriteBudget{postgres.DefaultWriteBudget(), long}
		},
	} {
		t.Run(name, func(t *testing.T) {
			invalid := opts
			mutate(&invalid)
			err := bearerapi.Run(t.Context(), invalid, cfg, func(*pgxpool.Pool, bearerapi.Config, *proc.Scope) (bearerapi.API, error) {
				t.Fatal("invalid options reached mount")
				return bearerapi.API{}, nil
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
				if _, cause := pgapi.Failure(err); cause != want {
					t.Fatalf("startup cause = %q, want %q", cause, want)
				}
			}
		})
	}
	opts.Scope = ""
	for _, failure := range []string{"missing_routes", "mismatch", "mount", "missing_schema", "missing_access", "extra", "panic"} {
		t.Run(failure, func(t *testing.T) {
			var closes, probes int
			failed := errors.New("assembly refused")
			var saved *proc.Scope
			err := bearerapi.Run(t.Context(), opts, cfg, func(pool *pgxpool.Pool, _ bearerapi.Config, extra *proc.Scope) (bearerapi.API, error) {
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
				policy := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}
				group := web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /private-canary", "list", []string{"read"}, func(http.ResponseWriter, *http.Request) {})
				}, Policies: map[string]web.RoutePolicy{"list": policy}}
				checks := bearerapi.API{Schema: accepted, Access: accepted, Routes: []web.Routes{group}}
				switch failure {
				case "panic":
					panic("private-canary")
				case "missing_routes":
					checks.Routes = nil
				case "mismatch":
					policy.Scopes[0] = "private-scope"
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
			if failure == "missing_routes" || failure == "mismatch" {
				reason := "missing_routes"
				if failure == "mismatch" {
					reason = "scope_mismatch"
				}
				if _, cause := pgapi.Failure(err); cause != "configuration_invalid component=routes reason="+reason {
					t.Fatalf("route diagnostic: %s", cause)
				}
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

func TestRunEnforcesContractScopesBeforeCustomPolicy(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	dir := peertest.WriteStandardPKI(t, time.Now())
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "orders-web", Audience: "orders-api"}
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	opts := bearerapi.Options{Owner: "orders", ServiceName: "orders-api", StartupTimeout: 5 * time.Second}
	cfg := bearerapi.Config{ListenOn: addr, MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 2000, ShutdownWaitMillis: 5000, Postgres: fix.Config("orders", "orders_app")}
	cfg.TLS.CertFile, cfg.TLS.KeyFile = dir+"/server.pem", dir+"/server.key"
	cfg.Identity = identity.BearerConfig{TrustSource: issuer.TrustSource(t), Profile: profile}
	var policyCalls atomic.Int32
	customPolicy := web.RoutePolicy{
		Scopes: []string{"orders.read", "orders.cancel"},
		Protect: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				policyCalls.Add(1)
				next.ServeHTTP(w, r)
			})
		},
	}
	accepted := func(context.Context) error { return nil }
	runCtx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- bearerapi.Run(runCtx, opts, cfg, func(*pgxpool.Pool, bearerapi.Config, *proc.Scope) (bearerapi.API, error) {
			return bearerapi.API{
				Routes: []web.Routes{{
					Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
						register("POST /orders/cancel", "cancel", []string{"orders.cancel", "orders.read"}, func(w http.ResponseWriter, _ *http.Request) {
							w.WriteHeader(http.StatusNoContent)
						})
					},
					Policies: map[string]web.RoutePolicy{"cancel": customPolicy},
				}},
				Schema: accepted,
				Access: accepted,
			}, nil
		})
	}()
	pemBytes, err := os.ReadFile(dir + "/ca.pem")
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemBytes) {
		t.Fatal("invalid test CA")
	}
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	t.Cleanup(client.CloseIdleConnections)
	deadline := time.Now().Add(5 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("server exited before ready: %v", err)
		default:
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+addr+"/readyz", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !ready {
		t.Fatal("server did not become ready")
	}
	for _, tc := range []struct {
		name      string
		token     string
		wantCode  int
		wantCalls int32
	}{
		{"missing_token", "", http.StatusUnauthorized, 0},
		{"missing_scope", issuer.AccessToken(t, profile, "alice", "orders.read"), http.StatusForbidden, 0},
		{"all_scopes", issuer.AccessToken(t, profile, "alice", "orders.read", "orders.cancel"), http.StatusNoContent, 1},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+addr+"/orders/cancel", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != tc.wantCode || policyCalls.Load() != tc.wantCalls {
			t.Fatalf("%s: status=%d calls=%d body=%s", tc.name, resp.StatusCode, policyCalls.Load(), body)
		}
		if tc.wantCode == http.StatusForbidden && !strings.Contains(string(body), `"code":"forbidden"`) {
			t.Fatalf("%s: body=%s", tc.name, body)
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Fatalf("shutdown = %v", err)
	}
}
