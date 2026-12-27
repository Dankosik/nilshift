package pgpeer_test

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

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/pgpeer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestLocalMaterialBeforeDatabase(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	files := peertest.TLSFiles(dir, "server")
	password := filepath.Join(dir, "db-password")
	if err := os.WriteFile(password, []byte("private-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	c := pgpeer.Config{
		RPC: peerapi.Config{
			Server:       service.Server{ListenOn: "127.0.0.1:1234", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
			AllowedPeers: []string{"worker.test"}, TLS: files,
		},
		Postgres: postgres.Config{Address: lis.Addr().String(), User: "schedule_app", Database: "schedule", CAFile: files.CAFile, PasswordFile: password, MaxConns: 2},
	}
	opts := pgpeer.Options{Name: "schedule", Open: postgres.NewPool, Methods: []string{"/schedule.Route/Read", health.Health_Check_FullMethodName}}
	checked := false
	run := func() error {
		return pgpeer.Run(t.Context(), c, opts, func(ctx context.Context, pool *pgxpool.Pool) error {
			checked = true
			return pool.Ping(ctx)
		}, func(*grpc.Server, *pgxpool.Pool) { t.Error("registered without database access") })
	}
	c.RPC.TLS.KeyFile = filepath.Join(dir, "private-canary")
	if err := run(); checked || pgpeer.Reason(err) != "configuration_invalid component=rpc field=KeyFile reason=unreadable" {
		t.Fatalf("before pool: checked=%v err=%v", checked, err)
	}
	c.RPC.TLS = files
	opts.Methods = opts.Methods[:1]
	if err := run(); checked || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("missing health policy: %v", err)
	}
	opts.Methods = append(opts.Methods, health.Health_Check_FullMethodName)
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	if err := run(); !checked || pgpeer.Reason(err) != "postgres_unavailable" {
		t.Fatalf("database: checked=%v reason=%s err=%v", checked, pgpeer.Reason(err), err)
	}
}

func TestDelegatedTLSUsesPreparedPeers(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	c := pgpeer.Config{RPC: peerapi.Config{
		Server: service.Server{ListenOn: "127.0.0.1:1234", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
		TLS:    peertest.TLSFiles(dir, "server"), AllowedPeers: []string{"*.test"},
	}}
	poolError := errors.New("pool open failed")
	opts := pgpeer.Options{Open: func(context.Context, string, postgres.Config) (*pgxpool.Pool, error) {
		return nil, poolError
	}}
	check := func(context.Context, *pgxpool.Pool) error { t.Fatal("checked without pool"); return nil }
	register := func(*grpc.Server, *pgxpool.Pool) { t.Fatal("registered without pool") }
	interceptor := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		return next(ctx, req)
	}
	run := func(peers []string) error {
		return pgpeer.RunDelegated(t.Context(), c, opts, check, register, func(context.Context, *proc.Scope) (pgpeer.PreparedDelegation, error) {
			return pgpeer.PreparedDelegation{Interceptor: interceptor, AllowedPeers: peers}, nil
		})
	}
	if got, _ := configerr.Diagnostic(run([]string{"worker.test", "worker.test"})); got != "configuration_invalid component=rpc field=AllowedPeers reason=conflict" {
		t.Fatalf("duplicate prepared peers: %s", got)
	}
	if err := run([]string{"worker.test"}); !errors.Is(err, poolError) {
		t.Fatalf("valid prepared peers should reach pool open: %v", err)
	}
	opts.Methods = []string{health.Health_Check_FullMethodName}
	if err := run([]string{"worker.test"}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("service-only methods with delegated policy: %v", err)
	}
}

func TestReasonRedactsAndPrioritizesDrain(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{configerr.ErrInvalid, "configuration_invalid"},
		{&proc.StartupError{Primary: configerr.ErrInvalid, Cleanup: proc.ErrCleanupTimeout}, "configuration_invalid"},
		{errors.Join(peer.ErrServe, peer.ErrDrainTimeout, proc.ErrCleanupTimeout), "rpc_drain_timeout"},
		{errors.Join(peer.ErrServe, proc.ErrCleanupTimeout), "cleanup_timeout"},
		{peer.ErrServe, "serve_failed"},
		{peer.ErrListen, "listen_failed"},
		{context.Canceled, "startup_canceled"},
		{context.DeadlineExceeded, "startup_timeout"},
		{postgres.ErrTarget, "postgres_target"},
		{pgpeer.ErrTrust, "trust_unavailable"},
		{nil, "unexpected_error"},
	} {
		got := pgpeer.Reason(errors.Join(tc.err, errors.New("private-canary")))
		if got != tc.want {
			t.Errorf("%v: got %q; want %q", tc.err, got, tc.want)
		}
	}
}
