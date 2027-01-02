package bearerapi_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/internal/platform/web/pgapi"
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
		opts := bearerapi.Options{Owner: "orders", ServiceName: "orders-api", Scope: "orders.read", StartupTimeout: time.Second}
		if os.Getenv("BEARERAPI_TEST_DEFAULT_FILE") == "1" {
			os.Args = []string{"orders"}
			opts.ConfigFile = file
		} else {
			os.Args = []string{"orders", "-f", file}
		}
		bearerapi.Main(opts,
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
	for _, defaultFile := range []string{"0", "1"} {
		t.Run("default_file_"+defaultFile, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCommandValidatesProductOnceBeforeOpeningPool$")
			cmd.Env = append(os.Environ(), "BEARERAPI_TEST_CONFIG="+file, "BEARERAPI_TEST_DEFAULT_FILE="+defaultFile)
			out, err := cmd.CombinedOutput()
			if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 ||
				!strings.HasPrefix(string(out), "validated\norders phase=startup outcome=failed cause=configuration_invalid component=postgres ") {
				t.Fatalf("command returned %v, output %q", err, out)
			}
		})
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
	if err := bearerapi.Run[bearerapi.Config](t.Context(), opts, bearerapi.Config{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil mount = %v, want ErrAssembly", err)
	}
	if err := bearerapi.RunPrepared[bearerapi.Config](t.Context(), opts, bearerapi.Config{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil prepare = %v, want ErrAssembly", err)
	}
	badIdentity := cfg
	badIdentity.Identity.Audience = ""
	badIdentity.Postgres = postgres.Config{}
	if err := bearerapi.Run(t.Context(), opts, badIdentity, func(*pgxpool.Pool, bearerapi.Config, *proc.Scope) (bearerapi.API, error) {
		t.Fatal("invalid identity reached mount")
		return bearerapi.API{}, nil
	}); !errors.Is(err, identity.ErrConfig) {
		t.Fatalf("invalid identity = %v, want identity.ErrConfig", err)
	}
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
	t.Run("missing builder", func(t *testing.T) {
		closed := 0
		err := bearerapi.RunPrepared(t.Context(), opts, cfg, func(_ bearerapi.Config, life *proc.Scope) (bearerapi.BuildAPI, error) {
			return nil, life.OwnClose(func() { closed++ })
		})
		if !errors.Is(err, configerr.ErrAssembly) || closed != 1 {
			t.Fatalf("startup returned %v, released %d times", err, closed)
		}
	})
	for _, failure := range []string{"missing_routes", "mount", "missing_access"} {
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
				case "missing_routes":
					checks.Routes = nil
				case "mount":
					return checks, failed
				case "missing_access":
					checks.Access = nil
				}
				return checks, nil
			})
			if err == nil || closes != 1 {
				t.Fatalf("startup returned %v, released %d times", err, closes)
			}
			if failure == "missing_routes" {
				if _, cause := pgapi.Failure(err); cause != "configuration_invalid component=routes reason=missing_routes" {
					t.Fatalf("route diagnostic: %s", cause)
				}
			}
			if !errors.Is(saved.OnDrain(func(context.Context) error { return nil }), proc.ErrRegistration) {
				t.Fatal("failed mount accepted a new user")
			}
			if probes != 0 {
				t.Fatal("checked resources with incomplete assembly")
			}
		})
	}
}

func TestHoursAlongsideSignedPOST(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	dir := peertest.WriteStandardPKI(t, time.Now())
	issuer := bearertest.NewIssuer(t)
	opts := bearerapi.Options{Owner: "shop", ServiceName: "shop", Scope: "read", StartupTimeout: 5 * time.Second}
	cfg := bearerapi.Config{
		Postgres: fix.Config("shop", "shop_app"), ListenOn: bearertest.LoopbackAddress(t),
		TimeoutMillis: 2000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 5000,
		TLS: web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
	}
	cfg.Identity.TrustSource = issuer.TrustSource(t)
	cfg.Identity.ClientID, cfg.Identity.Audience = "web", "shop"
	var policyCalls, registerCalls, protectCalls atomic.Int32
	mount := func(*pgxpool.Pool, bearerapi.Config, *proc.Scope) (bearerapi.API, error) {
		accepted := func(context.Context) error { return nil }
		private := web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
			registerCalls.Add(1)
			register("GET /orders/{id}", "orders", []string{"orders"}, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
		}, Policies: map[string]web.RoutePolicy{"orders": {Scopes: []string{"orders"}, Protect: func(h http.Handler) http.Handler {
			protectCalls.Add(1)
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				policyCalls.Add(1)
				h.ServeHTTP(w, r)
			})
		}}}}
		return bearerapi.API{
			Routes: []web.Routes{private}, Schema: accepted, Access: accepted,
			PublicGETs: []web.PublicGET{
				{Path: "/hours", Handler: func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
				}},
			},
			SignedPOSTs: []bearerapi.SignedPOST{
				func(context.Context) (string, http.Handler, error) {
					return "POST /notice", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						w.WriteHeader(http.StatusAccepted)
					}), nil
				},
			},
			Middleware: func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("X-Custom-Edge", "bearerapi")
					if r.Method == http.MethodOptions {
						w.WriteHeader(http.StatusNoContent)
						return
					}
					next.ServeHTTP(w, r)
				})
			},
		}, nil
	}
	baseURL := "https://" + cfg.ListenOn
	client := bearertest.ReadyClient(t, dir+"/ca.pem", baseURL, func(ctx context.Context) error {
		return bearerapi.Run(ctx, opts, cfg, mount)
	})
	if registerCalls.Load() != 1 || protectCalls.Load() != 1 {
		t.Fatalf("routes registered %d times and protected %d times, want 1 each", registerCalls.Load(), protectCalls.Load())
	}
	for _, tc := range []struct {
		method, target, token string
		want                  int
		wantEdge              bool
	}{
		{"GET", "/hours", "", 200, true},
		{"OPTIONS", "/orders/9", "", 204, true},
		{"GET", "/%68ours", "", 401, true},
		{"GET", "/livez", "", 200, false},
		{"GET", "/readyz", "", 200, false},
		{"POST", "/notice", "", 202, true},
		{"GET", "/notice", "", 405, true},
		{"POST", "/%6eotice", "", 401, true},
		{"GET", "/orders/9", "", 401, true},
		{"GET", "/orders/9", issuer.AccessToken(t, cfg.Identity.Profile, "alice", "orders"), 403, true},
		{"GET", "/orders/9", issuer.AccessToken(t, cfg.Identity.Profile, "alice", "read"), 403, true},
		{"GET", "/orders/9", issuer.AccessToken(t, cfg.Identity.Profile, "alice", "read", "orders"), 204, true},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, baseURL+tc.target, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.want || res.Header.Get("Location") != "" ||
			tc.want == 405 && res.Header.Get("Allow") != "POST" ||
			(res.Header.Get("WWW-Authenticate") == "Bearer") != (tc.want == 401) ||
			(res.Header.Get("X-Custom-Edge") == "bearerapi") != tc.wantEdge {
			t.Fatalf("%s %s: HTTP %d %v, want %d edge=%t", tc.method, tc.target, res.StatusCode, res.Header, tc.want, tc.wantEdge)
		}
	}
	if got := policyCalls.Load(); got != 1 {
		t.Fatalf("custom policy called %d times, want 1", got)
	}
}

func TestSignedPOSTCollisionWithProtectedRouteAndNilMiddlewareRejected(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	dir := peertest.WriteStandardPKI(t, time.Now())
	issuer := bearertest.NewIssuer(t)
	opts := bearerapi.Options{Owner: "shop", ServiceName: "shop", StartupTimeout: time.Second}
	cfg := bearerapi.Config{
		Postgres: fix.Config("shop", "shop_app"), ListenOn: bearertest.LoopbackAddress(t),
		TimeoutMillis: 2000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 5000,
		TLS: web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
	}
	cfg.Identity.TrustSource = issuer.TrustSource(t)
	cfg.Identity.ClientID, cfg.Identity.Audience = "web", "shop"
	accepted := func(context.Context) error { return nil }
	var registerCalls, protectCalls atomic.Int32
	private := web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		registerCalls.Add(1)
		register("GET /orders/{id}", "orders", []string{"orders"}, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
	}, Policies: map[string]web.RoutePolicy{"orders": {Scopes: []string{"orders"}, Protect: func(h http.Handler) http.Handler {
		protectCalls.Add(1)
		return h
	}}}}

	err := bearerapi.Run(t.Context(), opts, cfg, func(*pgxpool.Pool, bearerapi.Config, *proc.Scope) (bearerapi.API, error) {
		return bearerapi.API{
			Routes: []web.Routes{private}, Schema: accepted, Access: accepted,
			SignedPOSTs: []bearerapi.SignedPOST{
				func(context.Context) (string, http.Handler, error) {
					return "POST /orders/9", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil
				},
			},
		}, nil
	})
	if d, ok := configerr.Details(err); !ok || d.Component != "routes" || d.Reason != "reserved_path" {
		t.Fatalf("signed POST colliding with protected route: err=%v detail=%+v", err, d)
	}
	if registerCalls.Load() != 1 || protectCalls.Load() != 1 {
		t.Fatalf("colliding signed POST registered %d times and protected %d times, want 1 each", registerCalls.Load(), protectCalls.Load())
	}

	err = bearerapi.Run(t.Context(), opts, cfg, func(*pgxpool.Pool, bearerapi.Config, *proc.Scope) (bearerapi.API, error) {
		return bearerapi.API{
			Routes: []web.Routes{private}, Schema: accepted, Access: accepted,
			Middleware: func(http.Handler) http.Handler { return nil },
		}, nil
	})
	if !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil-returning middleware = %v, want ErrAssembly", err)
	}
}

func TestConfigPromotedValidation(t *testing.T) {
	valid := bearerapi.Config{
		ListenOn:           "127.0.0.1:8443",
		TimeoutMillis:      2000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      8,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid.Validate() = %v", err)
	}
	if err := service.ValidateConfig(&valid); err != nil {
		t.Fatalf("ValidateConfig(valid) = %v", err)
	}
	badShutdown := valid
	badShutdown.ShutdownWaitMillis = 4500
	for _, err := range []error{badShutdown.Validate(), service.ValidateConfig(&badShutdown)} {
		if d, ok := configerr.Details(err); !ok || d.Component != "http" || d.Field != "ShutdownWaitMillis" {
			t.Fatalf("invalid HTTPS shutdown = %v (detail=%+v)", err, d)
		}
	}
	badTelemetry := valid
	badTelemetry.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "invalid"}
	for _, err := range []error{badTelemetry.Validate(), service.ValidateConfig(&badTelemetry)} {
		if d, ok := configerr.Details(err); !ok || d.Component != "telemetry" {
			t.Fatalf("invalid telemetry = %v (detail=%+v)", err, d)
		}
	}
}
