package bearerhttp_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerhttp"
)

type productBearerConfig struct {
	bearerhttp.Config `yaml:",inline"`
	Region            string `yaml:"Region"`
}

func (c productBearerConfig) Validate() error {
	if c.Region == "" {
		return configerr.New("quotes").Field("Region", configerr.Required)
	}
	return nil
}

func TestRefuseInvalidIdentityBeforeMount(t *testing.T) {
	opts := bearerhttp.Options{ServiceName: "portal", StartupTimeout: time.Second}
	if err := bearerhttp.Run[bearerhttp.Config](t.Context(), opts, bearerhttp.Config{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil mount = %v, want ErrAssembly", err)
	}
	err := bearerhttp.Run(t.Context(), opts, bearerhttp.Config{
		ListenOn: "127.0.0.1:8443", TimeoutMillis: 2000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 5000,
	}, func(context.Context, bearerhttp.Config, *proc.Scope, *identity.Trust) (bearerhttp.API, error) {
		t.Fatal("mount ran with missing trust")
		return bearerhttp.API{}, nil
	})
	if !errors.Is(err, identity.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("startup = %v", err)
	}
	dir := peertest.WriteStandardPKI(t, time.Now())
	issuer := bearertest.NewIssuer(t)
	valid := bearerhttp.Config{
		ListenOn: bearertest.LoopbackAddress(t), TimeoutMillis: 2000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 5000,
		TLS:      web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
		Identity: identity.BearerConfig{TrustSource: issuer.TrustSource(t), ClientID: "web", Audience: "portal"},
	}
	if d, ok := configerr.Details(bearerhttp.Run(t.Context(), opts, productBearerConfig{Config: valid}, func(context.Context, productBearerConfig, *proc.Scope, *identity.Trust) (bearerhttp.API, error) {
		t.Fatal("invalid product config reached mount")
		return bearerhttp.API{}, nil
	})); !ok || d.Component != "quotes" || d.Field != "Region" {
		t.Fatalf("invalid product config = %+v", d)
	}
	for _, tc := range []struct {
		field string
		opts  bearerhttp.Options
	}{
		{"StartupTimeout", bearerhttp.Options{ServiceName: "portal"}},
		{"ServiceName", bearerhttp.Options{StartupTimeout: time.Second}},
	} {
		err := bearerhttp.Run(t.Context(), tc.opts, valid, func(context.Context, bearerhttp.Config, *proc.Scope, *identity.Trust) (bearerhttp.API, error) {
			t.Fatalf("mount ran with invalid %s", tc.field)
			return bearerhttp.API{}, nil
		})
		if d, ok := configerr.Details(err); !ok || d.Field != tc.field {
			t.Errorf("invalid %s = %v (details=%+v)", tc.field, err, d)
		}
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid bearerhttp.Config rejected: %v", err)
	}
	if err := service.ValidateConfig(&valid); err != nil {
		t.Fatalf("ValidateConfig(valid) = %v", err)
	}
	badShutdown := valid
	badShutdown.ShutdownWaitMillis = 4500
	for _, err := range []error{badShutdown.Validate(), service.ValidateConfig(&badShutdown)} {
		if d, ok := configerr.Details(err); !ok || d.Component != "http" || d.Field != "ShutdownWaitMillis" {
			t.Fatalf("invalid HTTPS shutdown = %v (details=%+v)", err, d)
		}
	}
	badTelemetry := valid
	badTelemetry.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "invalid"}
	for _, err := range []error{badTelemetry.Validate(), service.ValidateConfig(&badTelemetry)} {
		if d, ok := configerr.Details(err); !ok || d.Component != "telemetry" {
			t.Fatalf("invalid telemetry = %v (details=%+v)", err, d)
		}
	}
	private := web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("GET /shop/orders", "orders", []string{"read"}, func(http.ResponseWriter, *http.Request) {})
	}, Policies: map[string]web.RoutePolicy{"orders": {Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}}}
	nilMW := bearerhttp.Run(t.Context(), opts, valid, func(context.Context, bearerhttp.Config, *proc.Scope, *identity.Trust) (bearerhttp.API, error) {
		return bearerhttp.API{
			Routes:     []web.Routes{private},
			Middleware: func(http.Handler) http.Handler { return nil },
		}, nil
	})
	if !errors.Is(nilMW, configerr.ErrAssembly) {
		t.Fatalf("nil-returning middleware = %v, want ErrAssembly", nilMW)
	}
}

func TestCommandDiagnostics(t *testing.T) {
	if mode := os.Getenv("BEARER_HTTP_TEST_MODE"); mode != "" {
		if mode == "default_file" {
			os.Args = []string{"quotes"}
		} else {
			os.Args = []string{"quotes", "-f", os.Getenv("BEARER_HTTP_TEST_CONFIG")}
		}
		switch mode {
		case "missing_policy":
			bearerhttp.Main(bearerhttp.Options{ServiceName: "quotes", StartupTimeout: 5 * time.Second}, func(_ context.Context, c bearerhttp.Config, _ *proc.Scope, _ *identity.Trust) (bearerhttp.API, error) {
				if c.Identity.ClientID != "web" || c.Identity.Audience != "quotes" {
					t.Fatal("missing profile")
				}
				return bearerhttp.API{Routes: []web.Routes{{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /private-canary", "list", []string{"read"}, func(http.ResponseWriter, *http.Request) {})
				}}}}, nil
			})
		case "default_file":
			bearerhttp.Main(bearerhttp.Options{ServiceName: "quotes", ConfigFile: os.Getenv("BEARER_HTTP_TEST_CONFIG"), StartupTimeout: 5 * time.Second}, func(_ context.Context, c bearerhttp.Config, _ *proc.Scope, _ *identity.Trust) (bearerhttp.API, error) {
				if c.Identity.ClientID != "web" || c.Identity.Audience != "quotes" {
					t.Fatal("missing profile")
				}
				return bearerhttp.API{Routes: []web.Routes{{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /private-canary", "list", []string{"read"}, func(http.ResponseWriter, *http.Request) {})
				}}}}, nil
			})
		case "nil_mount":
			bearerhttp.Main[bearerhttp.Config](bearerhttp.Options{ServiceName: "quotes", StartupTimeout: 5 * time.Second}, nil)
		case "startup_timeout":
			p := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}
			bearerhttp.Main(bearerhttp.Options{ServiceName: "quotes", StartupTimeout: 150 * time.Millisecond}, func(context.Context, bearerhttp.Config, *proc.Scope, *identity.Trust) (bearerhttp.API, error) {
				return bearerhttp.API{Routes: []web.Routes{{
					Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
						register("GET /quotes", "list", []string{"read"}, func(http.ResponseWriter, *http.Request) {})
					},
					Policies: map[string]web.RoutePolicy{"list": p},
				}}, PublicGETs: []web.PublicGET{{Path: "/hours", Handler: func(http.ResponseWriter, *http.Request) {}}}}, nil
			})
		}
		return
	}
	writeConfig := func(t *testing.T, dir string, source identity.TrustSource) string {
		t.Helper()
		cfg := fmt.Sprintf(`ListenOn: %s
TimeoutMillis: 2000
ShutdownWaitMillis: 5000
MaxBytes: 4096
MaxConcurrent: 8
TLS: {CertFile: %q, KeyFile: %q}
Identity: {Issuer: %q, CAFile: %q, ClientID: web, Audience: quotes}
`, bearertest.LoopbackAddress(t), dir+"/server.pem", dir+"/server.key", source.Issuer, source.CAFile)
		file := filepath.Join(dir, "quotes.yaml")
		if err := os.WriteFile(file, []byte(cfg), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	for _, tc := range []struct {
		mode, want string
		stall      bool
	}{
		{"missing_policy", "quotes configuration_invalid component=routes reason=missing_policy", false},
		{"default_file", "quotes configuration_invalid component=routes reason=missing_policy", false},
		{"nil_mount", "quotes assembly_invalid", false},
		{"startup_timeout", "quotes startup_timeout", true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			dir := peertest.WriteStandardPKI(t, time.Now())
			issuer := bearertest.NewIssuer(t)
			if tc.stall {
				issuer.SetDiscoveryHandler(func(_ http.ResponseWriter, r *http.Request) {
					<-r.Context().Done()
				})
			}
			file := writeConfig(t, dir, issuer.TrustSource(t))
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommandDiagnostics$")
			cmd.Env = append(os.Environ(), "BEARER_HTTP_TEST_MODE="+tc.mode, "BEARER_HTTP_TEST_CONFIG="+file)
			out, err := cmd.CombinedOutput()
			if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || !strings.Contains(string(out), tc.want) || strings.Contains(string(out), "private-canary") {
				t.Fatalf("mode %s: err=%v out=%s", tc.mode, err, out)
			}
			if !tc.stall && issuer.JWKSRequests.Load() != 0 {
				t.Fatalf("mode %s reached JWKS discovery", tc.mode)
			}
		})
	}
}

func TestPublicHours(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now())
	issuer := bearertest.NewIssuer(t)
	cfg := bearerhttp.Config{
		ListenOn: bearertest.LoopbackAddress(t), TimeoutMillis: 2000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 5000,
		TLS:      web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
		Identity: identity.BearerConfig{TrustSource: issuer.TrustSource(t), ClientID: "web", Audience: "shop"},
	}
	var policyCalls atomic.Int32
	private := web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("GET /shop/orders", "orders", []string{"read", "orders"}, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
	}, Policies: map[string]web.RoutePolicy{"orders": {Scopes: []string{"read", "orders"}, Protect: func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			policyCalls.Add(1)
			h.ServeHTTP(w, r)
		})
	}}}}
	baseURL := "https://" + cfg.ListenOn
	client := bearertest.ReadyClient(t, dir+"/ca.pem", baseURL, func(ctx context.Context) error {
		opts := bearerhttp.Options{ServiceName: "shop", StartupTimeout: 5 * time.Second}
		return bearerhttp.Run(ctx, opts, cfg, func(context.Context, bearerhttp.Config, *proc.Scope, *identity.Trust) (bearerhttp.API, error) {
			return bearerhttp.API{
				Routes: []web.Routes{private},
				PublicGETs: []web.PublicGET{
					{Path: "/shop/hours", Handler: func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("X-Shop-Hours", "9-17")
					}},
				},
				Middleware: func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("X-Custom-Edge", "bearerhttp")
						if r.Method == http.MethodOptions {
							w.WriteHeader(http.StatusNoContent)
							return
						}
						next.ServeHTTP(w, r)
					})
				},
			}, nil
		})
	})
	if issuer.JWKSRequests.Load() == 0 {
		t.Fatal("mixed service skipped trust readiness")
	}
	for _, tc := range []struct {
		method, target, token string
		want                  int
		wantEdge              bool
	}{
		{"GET", "/livez", "", 200, false},
		{"GET", "/readyz", "", 200, false},
		{"OPTIONS", "/shop/orders", "", 204, true},
		{"GET", "/shop/hours", "", 200, true},
		{"HEAD", "/shop/hours", "", 401, true},
		{"GET", "/shop/%68ours", "", 401, true},
		{"GET", "/shop/orders", "", 401, true},
		{"GET", "/shop/orders", issuer.AccessToken(t, cfg.Identity.Profile, "alice", "read"), 403, true},
		{"GET", "/shop/orders", issuer.AccessToken(t, cfg.Identity.Profile, "alice", "read", "orders"), 204, true},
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
			(res.Header.Get("WWW-Authenticate") == "Bearer") != (tc.want == 401) ||
			(res.Header.Get("X-Shop-Hours") == "9-17") != (tc.target == "/shop/hours" && tc.want == 200) ||
			(res.Header.Get("X-Custom-Edge") == "bearerhttp") != tc.wantEdge {
			t.Fatalf("%s %s: HTTP %d %v, want %d edge=%t", tc.method, tc.target, res.StatusCode, res.Header, tc.want, tc.wantEdge)
		}
	}
	if got := policyCalls.Load(); got != 1 {
		t.Fatalf("custom policy called %d times, want 1", got)
	}
}
