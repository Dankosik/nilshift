//go:build integration

package database_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func probeConfig(t *testing.T) service.LocalConfig {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := l.Addr().String()
	check(t, l.Close())
	return service.LocalConfig{Profile: "local", ListenOn: addr, TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 1}
}

func serveProbes(t *testing.T, serve func(context.Context) error) context.CancelFunc {
	t.Helper()
	ctx, drain := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx) }()
	t.Cleanup(func() {
		drain()
		if err := <-done; err != nil {
			t.Errorf("probe server: %v", err)
		}
	})
	return drain
}

func testReadinessUnderDatabasePressure(t *testing.T, pg *pgtest.Cluster) {
	pg.Prepare(t, "readiness", "app")
	admin := connect(t, pg.AdminDSN("readiness"))
	blocker := connect(t, pg.AdminDSN("readiness"))
	sql(t, admin, "CREATE TABLE app.effects (id int PRIMARY KEY); INSERT INTO app.effects VALUES (1); GRANT SELECT ON app.effects TO readiness_app")
	cfg := pg.Config("readiness_app")
	cfg.MaxConns = 1
	cfg.LockTimeoutMillis = 2000
	cfg.StatementTimeoutMillis = 3000
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "readiness", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))

	var succeeded atomic.Int32
	var held atomic.Bool
	started := make(chan struct{}, 1)
	ready := func(ctx context.Context) bool {
		if held.Load() {
			started <- struct{}{}
		}
		if err := postgres.CheckAccess(ctx, pool, "SELECT EXISTS(SELECT id FROM app.effects WHERE id = 1)"); err != nil {
			return false
		}
		succeeded.Add(1)
		return true
	}
	h := probeConfig(t)
	httpServer, err := web.New(h.Server(), http.NewServeMux(), web.WithReady(ready))
	check(t, err)
	drainHTTP := serveProbes(t, httpServer.Serve)
	base := "http://" + h.ListenOn
	result := probe.WaitReady(ctx, base, 200, 4096)
	check(t, result.Err)
	if result.Status != 200 {
		t.Fatalf("initial HTTP readiness: %d", result.Status)
	}

	r := probeConfig(t)
	rpcServer, err := peer.NewServer(r, func(*grpc.Server) {}, peer.WithReadiness(ready))
	check(t, err)
	drainRPC := serveProbes(t, rpcServer.Serve)
	conn, err := grpc.NewClient("passthrough:///"+r.ListenOn, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(t, err)
	defer conn.Close()
	health := healthpb.NewHealthClient(conn)

	for _, tc := range []struct {
		name, ok, expired, unavailable string
		drain                          context.CancelFunc
		request                        func() string
	}{
		{"RPC", "SERVING", "DeadlineExceeded", "NOT_SERVING", drainRPC, func() string {
			resp, err := health.Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
			if err != nil {
				return status.Code(err).String()
			}
			return resp.GetStatus().String()
		}},
		{"HTTP", "200", "503", "503", drainHTTP, func() string {
			res := probe.Get(ctx, base+"/readyz", 4096)
			if res.Err != nil {
				return fmt.Sprintf("transport error %T", res.Err)
			}
			return strconv.Itoa(res.Status)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls sync.WaitGroup
			defer calls.Wait()
			send := func() <-chan string {
				result := make(chan string, 1)
				calls.Go(func() {
					start := time.Now()
					got := tc.request()
					t.Logf("%s after %s", got, time.Since(start))
					result <- got
				})
				return result
			}
			expect := func(got, want string) {
				t.Helper()
				if got != want {
					t.Fatalf("readiness = %s, want %s", got, want)
				}
			}
			live := func() {
				t.Helper()
				if res := probe.Get(ctx, base+"/livez", 4096); res.Err != nil || res.Status != 200 {
					t.Fatalf("liveness = %d (%T)", res.Status, res.Err)
				}
			}
			recovered := func() {
				t.Helper()
				expect(<-send(), tc.ok)
				var id int
				check(t, pool.QueryRow(ctx, "SELECT id FROM app.effects WHERE id = 1").Scan(&id))
				if id != 1 {
					t.Fatalf("work query returned %d", id)
				}
			}
			recovered()
			func() {
				lease, err := pool.Acquire(ctx)
				check(t, err)
				defer lease.Release()
				held.Store(true)
				defer held.Store(false)
				before := pool.Stat().CanceledAcquireCount()
				pending := send()
				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Fatal("probe did not start")
				}
				live()
				expect(<-pending, tc.expired)
				if pool.Stat().CanceledAcquireCount() != before+1 {
					t.Fatal("probe did not cancel exactly one pool wait")
				}
			}()
			recovered()
			sql(t, admin, "DELETE FROM app.effects WHERE id = 1")
			expect(<-send(), tc.unavailable)
			sql(t, admin, "INSERT INTO app.effects VALUES (1)")
			recovered()
			defer sqlCleanup(t, blocker, "ROLLBACK")
			for _, drain := range []bool{false, true} {
				sql(t, blocker, "BEGIN; LOCK TABLE app.effects IN ACCESS EXCLUSIVE MODE")
				before := succeeded.Load()
				pending := send()
				pgtest.AwaitSQL(t, admin, 5*time.Second, 5*time.Millisecond, `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='readiness_app' AND $1=ANY(pg_blocking_pids(pid)))`, blocker.PgConn().PID())
				live()
				if drain {
					tc.drain()
					sql(t, blocker, "ROLLBACK")
					expect(<-pending, tc.unavailable)
					if succeeded.Load() != before+1 {
						t.Fatal("blocked SQL did not succeed after drain began")
					}
				} else {
					expect(<-pending, tc.expired)
					sql(t, blocker, "ROLLBACK")
					recovered()
				}
			}
		})
	}
}
