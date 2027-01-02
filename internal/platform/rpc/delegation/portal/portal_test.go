package portal_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/rpc/delegation/portal"
	"example.com/backend/internal/platform/rpc/delegation/unary"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peerclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerhttp"
)

func TestPortalRequiresTokenEndpointBeforePeerHealth(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	secret := dir + "/secret"
	if err := os.WriteFile(secret, []byte("portal-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := portal.Portal[grpc.ClientConnInterface]{
		ServiceName: "portal", StartupTimeout: 5 * time.Second, Writes: budget.DefaultWrite(),
		NewClient: func(conn grpc.ClientConnInterface) grpc.ClientConnInterface { return conn },
		Routes: func(*unary.Target[grpc.ClientConnInterface], int64) web.Routes {
			return web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /items", "list", []string{"read"}, func(http.ResponseWriter, *http.Request) { t.Error("served before readiness") })
			}, Policies: map[string]web.RoutePolicy{"list": unary.Policy("read").Route()}}
		},
	}
	cfg := bearerhttp.Config{
		ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 8000,
		TLS:      web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
		Identity: identity.BearerConfig{TrustSource: iss.TrustSource(t), Profile: identity.Profile{ClientID: "web", Audience: "portal"}},
	}
	exchange := portal.ExchangeConfig{
		ClientID: "portal", ClientSecretFile: secret, Timeout: time.Second, MaxBytes: 4096,
	}
	owner := portal.Endpoint{Name: "owner", Audience: "owner-rpc", Peer: service.Peer{Target: "127.0.0.1:1", TimeoutMillis: 3000}, TLS: peertest.TLSFiles(dir, "portal.test"), ServerName: "server.test"}
	badExchange := exchange
	badExchange.ClientSecretFile = dir
	err := p.Run(t.Context(), cfg, badExchange, owner)
	if !errors.Is(err, identity.ErrConfig) || !errors.Is(err, regfile.ErrNotRegular) || err.Error() != "configuration_invalid component=identity field=ClientSecretFile reason=not_regular" {
		t.Fatalf("credential directory did not produce safe file diagnostics: %v", err)
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Fatal("loaded remote trust before rejecting the credential directory")
	}
	iss.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(w, map[string]string{"issuer": iss.URL, "jwks_uri": iss.JWKSURL})
	})
	missingCA := owner
	missingCA.TLS.CAFile = dir + "/missing.pem"
	err = p.Run(t.Context(), cfg, exchange, missingCA)
	if detail, ok := configerr.Details(err); !ok || detail.Field != "CAFile" || iss.JWKSRequests.Load() != 0 {
		t.Fatalf("owner credentials before discovery: %v, key fetches %d", err, iss.JWKSRequests.Load())
	}
	if err := p.Run(t.Context(), cfg, exchange, owner); !errors.Is(err, web.ErrTrust) || iss.JWKSRequests.Load() != 1 {
		t.Fatalf("missing token endpoint: %v, key fetches %d", err, iss.JWKSRequests.Load())
	}
	iss.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(w, map[string]string{"issuer": iss.URL, "jwks_uri": iss.JWKSURL, "token_endpoint": iss.TokenURL})
	})
	if err := p.Run(t.Context(), cfg, exchange, owner); !errors.Is(err, peerclient.ErrUnavailable) {
		t.Fatalf("discovery without a browser endpoint did not reach peer health: %v", err)
	}
}

func TestPortalEnforcesOwnerBudgetBeforeReadingCredentials(t *testing.T) {
	writes := budget.DefaultWrite()
	writes.MinimumRequest = 900 * time.Millisecond
	p := portal.Portal[grpc.ClientConnInterface]{
		Writes:    writes,
		NewClient: func(conn grpc.ClientConnInterface) grpc.ClientConnInterface { return conn },
		Routes: func(*unary.Target[grpc.ClientConnInterface], int64) web.Routes {
			t.Fatal("mounted without exchange credentials")
			return web.Routes{}
		},
	}
	cfg := bearerhttp.Config{
		ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000,
	}
	for _, tc := range []struct {
		http, rpc int64
		field     string
		reason    configerr.Reason
	}{
		{1000, 900, "TimeoutMillis", configerr.Conflict},
		{950, 901, "TimeoutMillis", configerr.OutOfRange},
		{951, 901, "ClientSecretFile", configerr.Required},
		{1000, 950, "ClientSecretFile", configerr.Required},
		{1000, 951, "TimeoutMillis", configerr.OutOfRange},
	} {
		c := cfg
		c.TimeoutMillis = tc.http
		endpoint := portal.Endpoint{Peer: service.Peer{Target: "127.0.0.1:8444", TimeoutMillis: tc.rpc}}
		err := p.Run(t.Context(), c, portal.ExchangeConfig{}, endpoint)
		if detail, ok := configerr.Details(err); !ok || detail.Field != tc.field || detail.Reason != string(tc.reason) {
			t.Fatalf("HTTP %dms, RPC %dms: %v, want %s %s", tc.http, tc.rpc, err, tc.field, tc.reason)
		}
	}
	cfg.MaxConcurrent = 0
	endpoint := portal.Endpoint{Peer: service.Peer{Target: "127.0.0.1:8444", TimeoutMillis: 901}}
	if detail, ok := configerr.Details(p.Run(t.Context(), cfg, portal.ExchangeConfig{}, endpoint)); !ok || detail.Field != "MaxConcurrent" {
		t.Fatalf("invalid server reached credentials: %+v", detail)
	}
	noRoutes := p
	noRoutes.Routes = nil
	if err := noRoutes.Run(t.Context(), cfg, portal.ExchangeConfig{}, endpoint); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil Routes = %v, want ErrAssembly", err)
	}
	noClient := p
	noClient.NewClient = nil
	if err := noClient.Run(t.Context(), cfg, portal.ExchangeConfig{}, endpoint); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil NewClient = %v, want ErrAssembly", err)
	}
}

func TestPortalMainLoadsStrictYAMLConfig(t *testing.T) {
	if file := os.Getenv("PORTAL_MAIN_TEST_CONFIG"); file != "" {
		os.Args = []string{"portal"}
		portal.Portal[grpc.ClientConnInterface]{
			ServiceName:    "portal",
			ConfigFile:     file,
			StartupTimeout: time.Second,
			Writes:         budget.DefaultWrite(),
			NewClient:      func(conn grpc.ClientConnInterface) grpc.ClientConnInterface { return conn },
			Routes: func(*unary.Target[grpc.ClientConnInterface], int64) web.Routes {
				return web.Routes{}
			},
		}.Main()
		return
	}
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	cfgPath := filepath.Join(dir, "portal.yaml")
	yamlBody := fmt.Sprintf(`ListenOn: 127.0.0.1:8443
TimeoutMillis: 4000
ShutdownWaitMillis: 8000
MaxBytes: 4096
MaxConcurrent: 4
TLS:
  CertFile: %q
  KeyFile: %q
Identity:
  Issuer: "https://127.0.0.1:9443"
  CAFile: %q
  ClientID: web
  Audience: portal
Exchange:
  ClientID: portal
  ClientSecretFile: %q
  Timeout: 1s
  MaxBytes: 4096
Endpoint:
  Name: owner
  Audience: owner-rpc
  ServerName: server.test
  Peer:
    Target: 127.0.0.1:1
    TimeoutMillis: 3000
  TLS:
    CAFile: %q
    CertFile: %q
    KeyFile: %q
`, dir+"/server.pem", dir+"/server.key", dir+"/ca.pem", dir, dir+"/ca.pem", dir+"/portal.test.pem", dir+"/portal.test.key")
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPortalMainLoadsStrictYAMLConfig$")
	cmd.Env = append(os.Environ(), "PORTAL_MAIN_TEST_CONFIG="+cfgPath)
	out, err := cmd.CombinedOutput()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 ||
		!strings.Contains(string(out), "portal configuration_invalid component=identity field=ClientSecretFile reason=not_regular") {
		t.Fatalf("portal.Main returned %v, output %q", err, out)
	}
}
