package bearerhttp_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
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
`, freeLoopbackAddress(t), dir+"/server.pem", dir+"/server.key", source.Issuer, source.CAFile)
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
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "quotes-web", Audience: "quotes-api"}
	addr := freeLoopbackAddress(t)
	cfg := bearerhttp.Config{
		ListenOn: addr, TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8,
		TLS:      web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
		Identity: identity.BearerConfig{TrustSource: issuer.TrustSource(t), Profile: profile},
	}
	var policyCalls atomic.Int32
	customPolicy := web.RoutePolicy{
		Scopes: []string{"quotes.read", "quotes.create"},
		Protect: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				policyCalls.Add(1)
				next.ServeHTTP(w, r)
			})
		},
	}
	runCtx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- bearerhttp.Run(runCtx, "quotes", 5*time.Second, cfg, func(context.Context, *proc.Scope, *identity.Trust) ([]web.Routes, error) {
			return []web.Routes{{
				Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("POST /quotes", "create", []string{"quotes.create", "quotes.read"}, func(w http.ResponseWriter, _ *http.Request) {
						w.WriteHeader(http.StatusNoContent)
					})
				},
				Policies: map[string]web.RoutePolicy{"create": customPolicy},
			}}, nil
		})
	}()
	client := loopbackTLSClient(t, dir+"/ca.pem")
	waitReady(t, client, "https://"+addr+"/readyz", done)

	for _, tc := range []struct {
		name      string
		token     string
		wantCode  int
		wantCalls int32
	}{
		{"missing_token", "", http.StatusUnauthorized, 0},
		{"missing_scope", issuer.AccessToken(t, profile, "alice", "quotes.read"), http.StatusForbidden, 0},
		{"all_scopes", issuer.AccessToken(t, profile, "alice", "quotes.read", "quotes.create"), http.StatusNoContent, 1},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+addr+"/quotes", http.NoBody)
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

func freeLoopbackAddress(t *testing.T) string {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func loopbackTLSClient(t *testing.T, caFile string) *http.Client {
	t.Helper()
	pemBytes, err := os.ReadFile(caFile)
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
	return client
}

func waitReady(t *testing.T, client *http.Client, url string, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("server exited before ready: %v", err)
		default:
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("server at %s did not become ready", url)
}
