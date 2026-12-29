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
	"testing"
	"time"

	"example.com/backend/internal/platform/bearerhttp"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestRefuseInvalidIdentityBeforeMount(t *testing.T) {
	if err := bearerhttp.Run(t.Context(), "portal", time.Second, bearerhttp.Config{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil mount = %v, want ErrAssembly", err)
	}
	err := bearerhttp.Run(t.Context(), "portal", time.Second, bearerhttp.Config{}, func(context.Context, *proc.Scope, *identity.Trust) ([]web.Routes, error) {
		t.Fatal("mount ran with missing trust")
		return nil, nil
	})
	if !errors.Is(err, identity.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("startup = %v", err)
	}
}

func TestCommandDiagnostics(t *testing.T) {
	if mode := os.Getenv("BEARER_HTTP_TEST_MODE"); mode != "" {
		os.Args = []string{"quotes", "-f", os.Getenv("BEARER_HTTP_TEST_CONFIG")}
		switch mode {
		case "missing_policy":
			bearerhttp.Main("quotes", 5*time.Second, func(c bearerhttp.Config, _ *proc.Scope) ([]web.Routes, error) {
				if c.Identity.ClientID != "web" || c.Identity.Audience != "quotes" {
					t.Fatal("missing profile")
				}
				return []web.Routes{{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /private-canary", "list", []string{"read"}, func(http.ResponseWriter, *http.Request) {})
				}}}, nil
			})
		case "nil_mount":
			bearerhttp.Main[bearerhttp.Config]("quotes", 5*time.Second, nil)
		case "startup_timeout":
			p := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}
			bearerhttp.Main("quotes", 150*time.Millisecond, func(bearerhttp.Config, *proc.Scope) ([]web.Routes, error) {
				return []web.Routes{{
					Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
						register("GET /quotes", "list", []string{"read"}, func(http.ResponseWriter, *http.Request) {})
					},
					Policies: map[string]web.RoutePolicy{"list": p},
				}}, nil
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

func TestRunEnforcesContractScopesBeforeCustomPolicy(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now())
	tls := web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
	bearertest.CheckRouteScopes(t, dir+"/ca.pem", func(ctx context.Context, f bearertest.RouteFixture) error {
		cfg := bearerhttp.Config{Server: f.Server, TLS: tls, Identity: f.Identity}
		return bearerhttp.Run(ctx, "orders", 5*time.Second, cfg, func(context.Context, *proc.Scope, *identity.Trust) ([]web.Routes, error) {
			return f.Routes, nil
		})
	})
}
