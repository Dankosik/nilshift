package delegatedrpc_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegatedrpc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestDelegatedStartupRegistrationAndPreflight(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	files := peertest.TLSFiles(dir, "server")
	password := filepath.Join(dir, "postgres-password")
	if err := os.WriteFile(password, []byte("test-password"), 0o600); err != nil {
		t.Fatal(err)
	}
	issuer := bearertest.NewIssuer(t)
	cfg := delegatedrpc.Config{
		Server:   service.Server{ListenOn: occupied.Addr().String(), TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
		TLS:      files,
		Audience: "shipping",
		Trust:    issuer.TrustSource(t),
		Postgres: postgres.Config{Address: occupied.Addr().String(), Database: "shipping", User: "shipping_app", PasswordFile: password, CAFile: files.CAFile, MaxConns: 1},
	}
	desc := grpc.ServiceDesc{
		ServiceName: "shipping.ShipmentService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "CreateShipment",
			Handler: func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
				return &health.HealthCheckResponse{}, nil
			},
		}},
	}
	check := func(context.Context, *pgxpool.Pool) error { return nil }
	for _, tc := range []struct {
		method string
		valid  bool
	}{
		{method: "CancelShipment"},
		{method: "CreateShipment", valid: true},
	} {
		t.Run(tc.method, func(t *testing.T) {
			method := "/shipping.ShipmentService/" + tc.method
			methods := []string{method}
			opts := delegatedrpc.Options{
				Name: "shipping", Writes: postgres.DefaultWriteBudget(),
				Peers: map[string]delegation.PeerPolicy{
					"portal.test": {ClientID: "portal", Methods: methods},
					"worker.test": {ClientID: "worker", Methods: methods},
					"probe.test":  {CheckHealth: true},
				},
				Scopes: map[string][]string{method: {"shipping.write"}},
			}
			err := delegatedrpc.Run(t.Context(), cfg, opts, check, func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
				return func(g *grpc.Server) {
					g.RegisterService(&desc, struct{}{})
					methods[0] = "/shipping.ShipmentService/IrrelevantChange"
				}, nil
			})
			if tc.valid {
				if !errors.Is(err, peer.ErrListen) {
					t.Fatalf("valid registration must reach occupied listener: %v", err)
				}
				return
			}
			if got, _ := configerr.Diagnostic(err); got != "configuration_invalid component=rpc field=AllowedMethods reason=conflict" {
				t.Fatalf("invalid registration must precede listen: %v", err)
			}
		})
	}

	const validMethod = "/shipping.ShipmentService/CreateShipment"
	baseOpts := delegatedrpc.Options{
		Name: "shipping", Writes: postgres.DefaultWriteBudget(),
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {ClientID: "portal", Methods: []string{validMethod}},
			"probe.test":  {CheckHealth: true},
		},
		Scopes: map[string][]string{validMethod: {"shipping.write"}},
	}
	mount := func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
		t.Fatal("mounted after preflight failure")
		return nil, nil
	}

	t.Run("preflight_error", func(t *testing.T) {
		preflightErr := errors.New("schema_mismatch")
		opts := baseOpts
		opts.Preflight = func(context.Context, *pgxpool.Pool) error { return preflightErr }
		if err := delegatedrpc.Run(t.Context(), cfg, opts, check, mount); !errors.Is(err, preflightErr) {
			t.Fatalf("preflight error = %v, want %v", err, preflightErr)
		}
	})

	t.Run("trust_unavailable", func(t *testing.T) {
		dead, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		deadAddr := dead.Addr().String()
		_ = dead.Close()
		downCfg := cfg
		downCfg.Trust = identity.TrustSource{Issuer: "https://" + deadAddr, CAFile: files.CAFile}
		err = delegatedrpc.Run(t.Context(), downCfg, baseOpts, check, mount)
		if !errors.Is(err, pgpeer.ErrTrust) || !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("unavailable trust = %v, want ErrTrust wrapping identity.ErrUnavailable", err)
		}
	})
}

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
	}
	run := func() error {
		return delegatedrpc.Run(t.Context(), cfg, opts,
			func(context.Context, *pgxpool.Pool) error { t.Fatal("touched database"); return nil },
			func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
				t.Fatal("mounted service")
				return nil, nil
			})
	}
	if got, _ := configerr.Diagnostic(run()); got != "configuration_invalid component=identity field=Peers reason=required" {
		t.Fatalf("empty peers: %s", got)
	}
	opts.Peers = map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal", Methods: methods}}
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
	opts.Scopes = map[string][]string{methods[0]: {"shipping.write"}}
	if err := run(); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("valid local policy must reach database validation: %v", err)
	}
}
