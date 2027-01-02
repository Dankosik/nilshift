package pgpeer_test

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func exportedMetric(batch *colmetricspb.ExportMetricsServiceRequest, name string) *metricspb.Metric {
	for _, resource := range batch.GetResourceMetrics() {
		for _, scope := range resource.GetScopeMetrics() {
			for _, m := range scope.GetMetrics() {
				if m.GetName() == name {
					return m
				}
			}
		}
	}
	return nil
}

func collectorConfig(t *testing.T, handler http.HandlerFunc) *telemetry.Config {
	t.Helper()
	oteltest.IsolateGlobals(t)
	collector := httptest.NewTLSServer(handler)
	t.Cleanup(collector.Close)
	ca := filepath.Join(t.TempDir(), "collector.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: collector.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return &telemetry.Config{
		Enabled: true, Endpoint: strings.TrimPrefix(collector.URL, "https://"),
		CAFile: ca, SampleRatio: 1, ExportIntervalMillis: 60000,
	}
}

func TestRPCExportsOnDrain(t *testing.T) {
	var exports atomic.Int32
	var traces, calls, poolMetrics atomic.Bool
	collector := collectorConfig(t, func(w http.ResponseWriter, r *http.Request) {
		exports.Add(1)
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		switch r.URL.Path {
		case "/v1/traces":
			if strings.Contains(string(data), "grpc.health.v1.Health/Check") {
				traces.Store(true)
			}
		case "/v1/metrics":
			var batch colmetricspb.ExportMetricsServiceRequest
			if err := proto.Unmarshal(data, &batch); err != nil {
				t.Error(err)
				return
			}
			if len(exportedMetric(&batch, "rpc.server.call.duration").GetHistogram().GetDataPoints()) > 0 {
				calls.Store(true)
			}
			for _, point := range exportedMetric(&batch, "db_pool_connections").GetGauge().GetDataPoints() {
				for _, attr := range point.GetAttributes() {
					if attr.GetKey() == "db.pool.role" && attr.GetValue().GetStringValue() == "app" {
						poolMetrics.Store(true)
					}
				}
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := pgpeer.Config{
		Postgres: postgrestest.WriteFixture(t, "db-password").Config("schedule", "schedule_app"),
		RPC: peerapi.Config{
			Server:       service.Server{ListenOn: addr, TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
			AllowedPeers: []string{"worker.test"}, TLS: peertest.TLSFiles(dir, "server"),
		},
		Telemetry: collector,
	}
	opts := pgpeer.ServerOptions{Name: "schedule", Database: pgpeer.Application(postgres.DefaultWriteBudget()), Postgres: cfg.Postgres, Telemetry: cfg.Telemetry}
	creds, err := peertest.TLSFiles(dir, "worker.test").ClientCredentials("server.test")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(creds), grpc.WithNoProxy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var checks atomic.Int32
	mount := func(_ *pgxpool.Pool, life *proc.Scope) (func(*grpc.Server), error) {
		if err := life.Require(func(context.Context) error { checks.Add(1); return nil }); err != nil {
			return nil, err
		}
		return func(*grpc.Server) {
			if checks.Load() != 1 || !errors.Is(life.Require(func(context.Context) error { return nil }), proc.ErrRegistration) {
				t.Error("registered before startup checks or before sealing the scope")
			}
		}, nil
	}
	runServer := func(ctx context.Context, opts pgpeer.ServerOptions) error {
		return pgpeer.RunServer(ctx, opts, func(context.Context, *pgxpool.Pool) error { return nil },
			mount,
			func(_ *proc.Scope, register func(*grpc.Server), options ...peer.ServerOption) (*peer.Server, error) {
				return peer.NewTLSServer(cfg.RPC.Server, cfg.RPC.TLS, cfg.RPC.AllowedPeers, register, options...)
			})
	}
	invalid := opts
	invalid.Postgres.PasswordFile = filepath.Join(dir, "missing")
	if _, cause := pgpeer.Failure(runServer(ctx, invalid)); cause != "configuration_invalid component=postgres field=PasswordFile reason=unreadable" || exports.Load() != 0 {
		t.Fatalf("invalid database credentials: cause=%q exports=%d", cause, exports.Load())
	}

	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runServer(run, opts) }()
	reply, callErr := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	stop()
	if err := <-done; err != nil || callErr != nil || reply.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("run=%v health=%v call=%v", err, reply, callErr)
	}
	if checks.Load() != 2 {
		t.Errorf("mounted dependency checked %d times, want startup and health", checks.Load())
	}
	if !traces.Load() || !calls.Load() || !poolMetrics.Load() {
		t.Fatalf("traces=%t calls=%t pool=%t", traces.Load(), calls.Load(), poolMetrics.Load())
	}
}

func TestCollectorTimeoutLeavesTimeToClosePool(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	var received atomic.Bool
	collector := collectorConfig(t, func(_ http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
		}
		received.Store(true)
		<-r.Context().Done()
	})
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	cfg := pgpeer.Config{
		Telemetry: collector,
		Postgres:  postgrestest.WriteFixture(t, "db-password").Config("schedule", "schedule_app"),
		RPC: peerapi.Config{
			Server:       service.Server{ListenOn: "127.0.0.1:8801", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
			AllowedPeers: []string{"worker.test"}, TLS: peertest.TLSFiles(dir, "server"),
		},
	}
	opts := pgpeer.Options{Name: "schedule", Database: pgpeer.Application(postgres.DefaultWriteBudget()), Methods: peerapi.Allow()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var pool *pgxpool.Pool
	err := pgpeer.Run(ctx, cfg, opts, func(_ context.Context, p *pgxpool.Pool) error {
		pool = p
		t.Cleanup(p.Close)
		return postgres.ErrTarget
	}, func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
		return func(*grpc.Server) { t.Error("registered after failed readiness") }, nil
	})
	if !errors.Is(err, postgres.ErrTarget) || errors.Is(err, proc.ErrCleanupTimeout) || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("startup failure must preserve its cause and close the pool: %v", err)
	}
	if !received.Load() || !strings.Contains(logs.String(), "telemetry_stopped") {
		t.Fatalf("missing collector failure: %s", logs.String())
	}
}

func TestCleanupIncludesTelemetryFlushReserve(t *testing.T) {
	for _, tc := range []struct {
		name      string
		telemetry bool
	}{
		{"without_telemetry", false},
		{"with_telemetry", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var collector *telemetry.Config
			if tc.telemetry {
				collector = collectorConfig(t, func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					w.WriteHeader(http.StatusOK)
				})
			}
			dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
			cfg := pgpeer.Config{
				Telemetry: collector,
				Postgres:  postgrestest.WriteFixture(t, "db-password").Config("schedule", "schedule_app"),
				RPC: peerapi.Config{
					Server:       service.Server{ListenOn: "127.0.0.1:8802", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
					AllowedPeers: []string{"worker.test"}, TLS: peertest.TLSFiles(dir, "server"),
				},
			}
			opts := pgpeer.Options{Name: "schedule", Database: pgpeer.Application(postgres.DefaultWriteBudget()), Methods: peerapi.Allow()}
			var remaining time.Duration
			var hasDeadline bool
			err := pgpeer.Run(t.Context(), cfg, opts, func(_ context.Context, p *pgxpool.Pool) error {
				t.Cleanup(p.Close)
				return postgres.ErrTarget
			}, func(_ *pgxpool.Pool, life *proc.Scope) (func(*grpc.Server), error) {
				if err := life.OnClose(func(closeCtx context.Context) error {
					deadline, ok := closeCtx.Deadline()
					hasDeadline = ok
					if ok {
						remaining = time.Until(deadline)
					}
					return nil
				}); err != nil {
					return nil, err
				}
				return func(*grpc.Server) {}, nil
			})
			if !errors.Is(err, postgres.ErrTarget) || !hasDeadline {
				t.Fatalf("err=%v hasDeadline=%t", err, hasDeadline)
			}
			if tc.telemetry {
				if remaining <= time.Second+200*time.Millisecond || remaining > 1600*time.Millisecond {
					t.Fatalf("telemetry cleanup budget = %s, want >1.2s and <=1.6s", remaining)
				}
			} else if remaining > time.Second || remaining < 500*time.Millisecond {
				t.Fatalf("non-telemetry cleanup budget = %s, want in [500ms, 1s]", remaining)
			}
		})
	}
}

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
	addr := lis.Addr().String()
	defer lis.Close()
	baseCfg := pgpeer.Config{
		RPC: peerapi.Config{
			Server:       service.Server{ListenOn: "127.0.0.1:1234", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
			AllowedPeers: []string{"worker.test"}, TLS: files,
		},
		Postgres: postgres.Config{Address: addr, User: "schedule_app", Database: "schedule", CAFile: files.CAFile, PasswordFile: password, MaxConns: 2},
	}
	baseOpts := pgpeer.Options{Name: "schedule", Database: pgpeer.Application(postgres.DefaultWriteBudget()), Methods: peerapi.Allow("/schedule.Route/Read")}
	runWith := func(c pgpeer.Config, opts pgpeer.Options) (bool, error) {
		checked := false
		err := pgpeer.Run(t.Context(), c, opts, func(ctx context.Context, pool *pgxpool.Pool) error {
			checked = true
			return pool.Ping(ctx)
		}, func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
			return func(*grpc.Server) { t.Error("registered without database access") }, nil
		})
		return checked, err
	}
	for _, tc := range []struct {
		name      string
		mutate    func(*pgpeer.Config, *pgpeer.Options)
		wantErr   error
		wantCause string
	}{
		{
			name: "invalid_telemetry",
			mutate: func(c *pgpeer.Config, _ *pgpeer.Options) {
				c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "invalid"}
			},
			wantErr: telemetry.ErrConfig,
		},
		{
			name:      "unreadable_key",
			mutate:    func(c *pgpeer.Config, _ *pgpeer.Options) { c.RPC.TLS.KeyFile = filepath.Join(dir, "private-canary") },
			wantCause: "configuration_invalid component=rpc field=KeyFile reason=unreadable",
		},
		{
			name:    "invalid_methods",
			mutate:  func(_ *pgpeer.Config, o *pgpeer.Options) { o.Methods = peerapi.Allow("invalid") },
			wantErr: configerr.ErrInvalid,
		},
		{
			name:    "zero_database_profile",
			mutate:  func(_ *pgpeer.Config, o *pgpeer.Options) { o.Database = pgpeer.Database{} },
			wantErr: configerr.ErrAssembly,
		},
		{
			name:    "blank_projection",
			mutate:  func(_ *pgpeer.Config, o *pgpeer.Options) { o.Database = pgpeer.Reader("   ") },
			wantErr: configerr.ErrAssembly,
		},
		{
			name:    "zero_write_budget",
			mutate:  func(_ *pgpeer.Config, o *pgpeer.Options) { o.Database = pgpeer.Application(postgres.WriteBudget{}) },
			wantErr: configerr.ErrInvalid,
		},
		{
			name:    "insufficient_write_timeout",
			mutate:  func(c *pgpeer.Config, _ *pgpeer.Options) { c.RPC.Server.TimeoutMillis = 600 },
			wantErr: budget.ErrTimeoutConflict,
		},
		{
			name:      "reader_rejects_app_user",
			mutate:    func(_ *pgpeer.Config, o *pgpeer.Options) { o.Database = pgpeer.Reader("projection") },
			wantErr:   configerr.ErrInvalid,
			wantCause: "configuration_invalid component=postgres field=User reason=conflict",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, opts := baseCfg, baseOpts
			tc.mutate(&c, &opts)
			checked, err := runWith(c, opts)
			if checked {
				t.Fatalf("reached database check unexpectedly: %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if tc.wantCause != "" {
				if _, cause := pgpeer.Failure(err); cause != tc.wantCause {
					t.Fatalf("cause = %q, want %q (err=%v)", cause, tc.wantCause, err)
				}
			}
		})
	}

	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	readerCfg, readerOpts := baseCfg, baseOpts
	readerCfg.RPC.Server.TimeoutMillis = 600
	readerCfg.Postgres.User = "schedule_reader"
	readerOpts.Database = pgpeer.Reader("projection")
	if checked, err := runWith(readerCfg, readerOpts); checked {
		t.Fatalf("reader checked readiness before projection access: %v", err)
	} else if _, cause := pgpeer.Failure(err); cause != "postgres_unavailable" {
		t.Fatalf("reader skips write budget and runs preflight against database: reason=%s err=%v", cause, err)
	}

	appCfg, appOpts := baseCfg, baseOpts
	appCfg.RPC.Server.TimeoutMillis = 601
	preflightErr := errors.New("schema_mismatch")
	appOpts.Preflight = func(context.Context, *pgxpool.Pool) error { return preflightErr }
	if checked, err := runWith(appCfg, appOpts); checked || !errors.Is(err, preflightErr) {
		t.Fatalf("application preflight: checked=%v err=%v", checked, err)
	}
	appOpts.Preflight = nil
	if checked, err := runWith(appCfg, appOpts); !checked {
		t.Fatalf("database: checked=%v err=%v", checked, err)
	} else if _, cause := pgpeer.Failure(err); cause != "postgres_unavailable" {
		t.Fatalf("database: reason=%s err=%v", cause, err)
	}
}

func TestCanceledPreflightSkipsReadinessAndReleasesPool(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	cfg := pgpeer.Config{
		Postgres: postgrestest.WriteFixture(t, "db-password").Config("orders", "orders_app"),
		RPC: peerapi.Config{
			Server:       service.Server{ListenOn: "127.0.0.1:8801", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
			AllowedPeers: []string{"worker.test"},
			TLS:          peertest.TLSFiles(dir, "server"),
		},
	}
	var pool *pgxpool.Pool
	opts := pgpeer.Options{
		Name:     "orders",
		Database: pgpeer.Application(postgres.DefaultWriteBudget()),
		Methods:  peerapi.Allow(),
		Preflight: func(_ context.Context, p *pgxpool.Pool) error {
			pool = p
			t.Cleanup(p.Close)
			cancel()
			return nil
		},
	}
	err := pgpeer.Run(ctx, cfg, opts, func(ctx context.Context, _ *pgxpool.Pool) error {
		t.Errorf("started readiness after preflight cancellation: %v", ctx.Err())
		return nil
	}, func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
		t.Error("mounted server after cancellation")
		return nil, nil
	})
	if !errors.Is(err, context.Canceled) || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("canceled startup: err=%v pool=%p", err, pool)
	}
}

func TestMountFailureReleasesResources(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "worker.test")
	cfg := pgpeer.Config{
		Postgres: postgrestest.WriteFixture(t, "db-password").Config("orders", "orders_app"),
		RPC: peerapi.Config{
			Server:       service.Server{ListenOn: "127.0.0.1:8801", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
			AllowedPeers: []string{"worker.test"}, TLS: peertest.TLSFiles(dir, "server"),
		},
	}
	opts := pgpeer.Options{Name: "orders", Database: pgpeer.Application(postgres.DefaultWriteBudget()), Methods: peerapi.Allow()}
	check := func(context.Context, *pgxpool.Pool) error {
		t.Error("readiness after failed mount")
		return nil
	}
	if err := pgpeer.Run(t.Context(), cfg, opts, check, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil mount: %v", err)
	}
	failure := errors.New("producer unavailable")
	for _, tc := range []struct {
		name   string
		finish func(context.CancelFunc) (func(*grpc.Server), error)
		want   error
	}{
		{"nil registration", func(context.CancelFunc) (func(*grpc.Server), error) { return nil, nil }, configerr.ErrAssembly},
		{"panic", func(context.CancelFunc) (func(*grpc.Server), error) { panic("mount") }, proc.ErrAssembly},
		{"canceled", func(cancel context.CancelFunc) (func(*grpc.Server), error) {
			cancel()
			return func(*grpc.Server) { t.Error("registered after cancellation") }, nil
		}, context.Canceled},
		{"failure on cancellation", func(cancel context.CancelFunc) (func(*grpc.Server), error) {
			cancel()
			return nil, failure
		}, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var pool *pgxpool.Pool
			var released atomic.Int32
			err := pgpeer.Run(ctx, cfg, opts, check, func(p *pgxpool.Pool, life *proc.Scope) (func(*grpc.Server), error) {
				pool = p
				t.Cleanup(p.Close)
				if err := life.OwnClose(func() { released.Add(1) }); err != nil {
					return nil, err
				}
				return tc.finish(cancel)
			})
			if !errors.Is(err, tc.want) || ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
				t.Errorf("startup error = %v", err)
			}
			if released.Load() != 1 || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
				t.Fatalf("partial startup: releases=%d, pool=%p", released.Load(), pool)
			}
		})
	}
}

func TestRequiredCheckPanicReleasesPool(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	opts := pgpeer.ServerOptions{
		Name: "orders", Database: pgpeer.Application(postgres.DefaultWriteBudget()),
		Postgres: postgrestest.WriteFixture(t, "private-password").Config("orders", "orders_app"),
	}
	var pool *pgxpool.Pool
	err := pgpeer.RunServer(t.Context(), opts, func(_ context.Context, p *pgxpool.Pool) error {
		pool = p
		if _, ok := oteltest.CollectMetrics(t, reader)["db_pool_connections"]; !ok {
			t.Error("pool observation missing with an external meter")
		}
		t.Cleanup(p.Close)
		return nil
	}, func(_ *pgxpool.Pool, life *proc.Scope) (func(*grpc.Server), error) {
		if err := life.Require(func(context.Context) error { panic("private-canary") }); err != nil {
			return nil, err
		}
		return func(*grpc.Server) { t.Error("registered after a failed access check") }, nil
	},
		func(_ *proc.Scope, register func(*grpc.Server), options ...peer.ServerOption) (*peer.Server, error) {
			return peer.NewServer(service.LocalConfig{
				Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
			}, register, options...)
		})
	if !errors.Is(err, proc.ErrAssembly) || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("check panic: err=%v pool=%p", err, pool)
	}
	if _, ok := oteltest.CollectMetrics(t, reader)["db_pool_connections"]; ok {
		t.Error("pool observation survived cleanup")
	}
}

func TestServerStartupWithUnfinishedChild(t *testing.T) {
	for _, stage := range []string{"build", "access"} {
		t.Run(stage, func(t *testing.T) {
			oteltest.IsolateGlobals(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			spool, err := os.CreateTemp(t.TempDir(), "spool")
			if err != nil {
				t.Fatal(err)
			}
			defer spool.Close()
			refused := errors.New("printer offline")
			pending := errors.New("write pending")
			resume := make(chan struct{})
			written := make(chan error, 1)
			var stopping <-chan struct{}
			fail := func(startup context.Context) error {
				select {
				case <-stopping:
					t.Error("stop before startup refusal")
				default:
				}
				_, _, err := proc.Open(startup, time.Second, func(_ context.Context, child *proc.Scope) (int, error) {
					if err := child.OnDrain(func(context.Context) error { return pending }); err != nil {
						return 0, err
					}
					go func() {
						<-resume
						_, err := spool.WriteString("pallet-7\n")
						written <- err
					}()
					return 0, refused
				})
				return err
			}
			var pool *pgxpool.Pool
			opts := pgpeer.ServerOptions{
				Name: "orders", Database: pgpeer.Application(postgres.DefaultWriteBudget()),
				Postgres: postgrestest.WriteFixture(t, "private-password").Config("orders", "orders_app"),
			}
			ready := func(ctx context.Context, _ *pgxpool.Pool) error { return ctx.Err() }
			mount := func(p *pgxpool.Pool, life *proc.Scope) (func(*grpc.Server), error) {
				pool = p
				t.Cleanup(p.Close)
				if err := life.Require(fail); err != nil {
					return nil, err
				}
				return func(*grpc.Server) { t.Error("registered after a failed access check") }, nil
			}
			err = pgpeer.RunServer(ctx, opts, ready, mount, func(life *proc.Scope, register func(*grpc.Server), options ...peer.ServerOption) (*peer.Server, error) {
				stopping = life.Stopping()
				if err := life.OwnCloser(spool); err != nil {
					return nil, err
				}
				if stage == "build" {
					return nil, fail(ctx)
				}
				return peer.NewServer(service.LocalConfig{
					Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
				}, register, options...)
			})
			close(resume)
			if !errors.Is(err, refused) || !errors.Is(err, pending) || !errors.Is(err, proc.ErrDrain) || ctx.Err() != nil {
				t.Fatalf("RPC startup = %v, parent = %v", err, ctx.Err())
			}
			select {
			case <-stopping:
			default:
				t.Error("missing stop signal after startup refusal")
			}
			if err := <-written; err != nil {
				t.Errorf("last write after startup failure: %v", err)
			}
			if (pool != nil) != (stage == "access") || pool != nil && postgrestest.IsClosedPool(ctx, pool) {
				t.Fatalf("unexpected pool state after %s refusal", stage)
			}
		})
	}
}

func TestServerBuildBeforePool(t *testing.T) {
	opts := pgpeer.ServerOptions{
		Name: "orders", Database: pgpeer.Application(postgres.DefaultWriteBudget()),
	}
	check := func(context.Context, *pgxpool.Pool) error { t.Fatal("checked without pool"); return nil }
	mount := func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error) {
		t.Fatal("mounted without pool")
		return nil, nil
	}
	missing := opts
	missing.Database = pgpeer.Reader("")
	err := pgpeer.RunServer(t.Context(), missing, check, mount, func(*proc.Scope, func(*grpc.Server), ...peer.ServerOption) (*peer.Server, error) {
		t.Error("built a reader without a projection")
		return nil, pgpeer.ErrTrust
	})
	if !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("missing reader projection: %v", err)
	}
	for _, tc := range []struct{ buildErr, want error }{
		{pgpeer.ErrTrust, pgpeer.ErrTrust},
		{nil, configerr.ErrAssembly},
	} {
		released := false
		err := pgpeer.RunServer(t.Context(), opts, check, mount, func(life *proc.Scope, _ func(*grpc.Server), _ ...peer.ServerOption) (*peer.Server, error) {
			if err := life.OwnClose(func() { released = true }); err != nil {
				return nil, err
			}
			return nil, tc.buildErr
		})
		if !errors.Is(err, tc.want) || !released {
			t.Errorf("build error %v: startup = %v, released = %t", tc.buildErr, err, released)
		}
	}
}
