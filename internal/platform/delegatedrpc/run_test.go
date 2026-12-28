package delegatedrpc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/delegatedrpc"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

func TestLocalOwnerPolicyBeforeDatabase(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	files := peertest.TLSFiles(dir, "server")
	cfg := delegatedrpc.Config{
		Server: service.Server{ListenOn: "127.0.0.1:8950", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
		TLS:    files, Audience: "shipping",
		Trust: identity.TrustSource{Issuer: "https://issuer.test", CAFile: files.CAFile},
	}
	methods := []string{"/shipping.ShipmentService/CreateShipment"}
	opts := delegatedrpc.Options{
		Name: "shipping", Writes: postgres.DefaultWriteBudget(),
		Peers: map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal", Methods: methods}},
	}
	run := func() error {
		return delegatedrpc.Run(t.Context(), cfg, opts,
			func(context.Context, *pgxpool.Pool) error { t.Fatal("touched database"); return nil },
			func(*grpc.Server, *pgxpool.Pool) { t.Fatal("registered service") })
	}
	if got, _ := configerr.Diagnostic(run()); got != "configuration_invalid component=identity field=Methods reason=required" {
		t.Fatalf("no health policy: %s", got)
	}
	opts.Peers["probe.test"] = delegation.PeerPolicy{CheckHealth: true}
	methods[0] = health.Health_Check_FullMethodName
	if got, _ := configerr.Diagnostic(run()); got != "configuration_invalid component=identity field=Methods reason=conflict" {
		t.Fatalf("user-only health check: %s", got)
	}
	cfg.Server.TimeoutMillis = 600
	if diagnostic, _ := configerr.Diagnostic(run()); diagnostic != "configuration_invalid component=write field=TimeoutMillis reason=conflict" {
		t.Fatalf("insufficient command budget: %s", diagnostic)
	}
	methods[0] = "/shipping.ShipmentService/CreateShipment"
	cfg.Server.TimeoutMillis = 1000
	if got, _ := configerr.Diagnostic(run()); got != "configuration_invalid component=identity field=Scopes reason=invalid" {
		t.Fatalf("missing method policy: %s", got)
	}
	for _, scopes := range [][]string{nil, {}, {"bad scope"}, {"openid"}, {"offline_access"}} {
		opts.Scopes = map[string][]string{methods[0]: scopes}
		if got, _ := configerr.Diagnostic(run()); got != "configuration_invalid component=identity field=Scopes reason=invalid" {
			t.Fatalf("method scopes %q: %s", scopes, got)
		}
	}
	opts.Scopes = map[string][]string{methods[0]: {"shipping.write"}}
	cfg.Audience = ""
	if got, _ := configerr.Diagnostic(run()); got != "configuration_invalid component=identity field=Audience reason=invalid" {
		t.Fatalf("missing audience: %s", got)
	}
	cfg.Audience = "shipping"
	cfg.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "invalid"}
	if err := run(); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("invalid telemetry must fail before database: %v", err)
	}
	cfg.Telemetry = nil
	if err := run(); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("valid local policy must reach database validation: %v", err)
	}
}
