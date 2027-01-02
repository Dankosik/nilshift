//go:build integration

package database_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/pgtest"
)

func testPeerPoolDrain(t *testing.T, db *pgtest.Cluster) {
	db.Prepare(t, "schedule", "app")
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	for _, scenario := range []string{"drained", "blocked"} {
		t.Run(scenario, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			check(t, err)
			addr := l.Addr().String()
			check(t, l.Close())
			cfg := pgpeer.Config{
				Postgres: db.Config("schedule_app"),
				RPC: peerapi.Config{
					Server: service.Server{ListenOn: addr, TimeoutMillis: 650, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 2650},
					TLS:    peertest.TLSFiles(dir, "server"), AllowedPeers: []string{"worker.test"},
				},
			}
			opts := pgpeer.Options{Name: "schedule", Database: pgpeer.Application(postgres.DefaultWriteBudget()), Methods: peerapi.Allow()}
			entered := make(chan *pgxpool.Pool, 1)
			released, returned := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(released) })
			defer release()
			access := func(ctx context.Context, pool *pgxpool.Pool) error {
				if _, ok := peer.Identity(ctx); ok {
					defer close(returned)
					entered <- pool
					<-released
				}
				return pool.Ping(ctx)
			}
			creds, err := peertest.TLSFiles(dir, "worker.test").ClientCredentials("server.test")
			check(t, err)
			conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(creds), grpc.WithNoProxy())
			check(t, err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			run, stop := context.WithCancel(ctx)
			defer stop()
			done, call := make(chan error, 1), make(chan error, 1)
			mount := func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
				return func(*grpc.Server) {}, nil
			}
			go func() { done <- pgpeer.Run(run, cfg, opts, access, mount) }()
			go func() {
				_, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
				call <- err
			}()
			var pool *pgxpool.Pool
			select {
			case pool = <-entered:
			case err := <-call:
				t.Fatalf("RPC finished before access: %v", err)
			case err := <-done:
				t.Fatalf("startup: %v", err)
			}
			stop()
			if scenario == "drained" {
				release()
				check(t, <-call)
				check(t, <-done)
				if err := pool.Ping(ctx); err == nil || ctx.Err() != nil {
					t.Fatalf("expected closed pool after clean shutdown: %v", err)
				}
				return
			}
			select {
			case err := <-done:
				if !errors.Is(err, peer.ErrDrainTimeout) {
					t.Fatalf("blocked RPC: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("unbounded drain")
			}
			check(t, pool.Ping(ctx))
			release()
			<-returned
			pool.Close()
			if err := <-call; err == nil {
				t.Error("blocked RPC succeeded")
			}
		})
	}
}
