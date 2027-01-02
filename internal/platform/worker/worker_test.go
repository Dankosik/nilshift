package worker_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
)

func isolateTelemetry(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	oteltest.SetLogOutput(t, io.Discard)
	otel.SetMeterProvider(noop.NewMeterProvider())
}

type spyMeterProvider struct {
	metric.MeterProvider
	onUnregister func()
}

func (p *spyMeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return &spyMeter{Meter: p.MeterProvider.Meter(name, opts...), onUnregister: p.onUnregister}
}

type spyMeter struct {
	metric.Meter
	onUnregister func()
}

func (m *spyMeter) RegisterCallback(f metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	reg, err := m.Meter.RegisterCallback(f, instruments...)
	if err != nil {
		return nil, err
	}
	return &spyRegistration{Registration: reg, onUnregister: m.onUnregister}, nil
}

type spyRegistration struct {
	metric.Registration
	onUnregister func()
}

func (r *spyRegistration) Unregister() error {
	if r.onUnregister != nil {
		r.onUnregister()
	}
	return r.Registration.Unregister()
}

func collectPoolMetricNames(t *testing.T, reader *sdkmetric.ManualReader) map[string]bool {
	t.Helper()
	names := make(map[string]bool)
	for name := range oteltest.CollectMetrics(t, reader) {
		if strings.HasPrefix(name, "db_pool_") {
			names[name] = true
		}
	}
	return names
}

func startCollector(t *testing.T, handler http.HandlerFunc) (endpoint, caFile string) {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	caFile = filepath.Join(t.TempDir(), "collector-ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return strings.TrimPrefix(srv.URL, "https://"), caFile
}

func emitProbeTelemetry(ctx context.Context) {
	spanCtx, span := otel.Tracer("worker.test").Start(ctx, "worker.shutdown.probe")
	span.End()
	counter, err := otel.Meter("worker.test").Int64Counter("worker_probe_total")
	if err == nil {
		counter.Add(spanCtx, 1)
	}
}

func TestLoadConfigRejectsWrongTypeAsAssembly(t *testing.T) {
	cfg, err := worker.LoadConfig[*struct{}](t.Context(), "worker.yaml", nil)
	if cfg != nil || !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("invalid worker settings type: got %v, %v", cfg, err)
	}
}

func offlineWorker(fix postgrestest.Fixture) worker.Options {
	return worker.Options{
		Owner:       "orders",
		ServiceName: "orders-worker",
		Postgres:    fix.Config("orders", "orders_worker"),
		CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error { return ctx.Err() },
	}
}

func TestRunLifecycleAndDrainTimeoutLeakGuard(t *testing.T) {
	isolateTelemetry(t)
	fix := postgrestest.WriteFixture(t, "worker-pass-canary\n")
	opts := offlineWorker(fix)

	t.Run("normal_return_closes_pool", func(t *testing.T) {
		var poolRef *pgxpool.Pool
		err := worker.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef = pool
			return nil
		})
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
		if poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef) {
			t.Fatal("pool was not closed on clean return")
		}
	})

	t.Run("callback_panic_closes_pool_and_propagates", func(t *testing.T) {
		var poolRef *pgxpool.Pool
		const panicValue = "worker callback panic"
		defer func() {
			if got := recover(); got != panicValue {
				t.Errorf("Run panic = %v, want %v", got, panicValue)
			}
			if poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef) {
				t.Error("pool was not closed on callback panic")
			}
		}()
		_ = worker.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef = pool
			panic(panicValue)
		})
	})

	t.Run("drain_timeout_skips_pool_close_metric_unregister_and_telemetry_flush", func(t *testing.T) {
		isolateTelemetry(t)
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		t.Cleanup(func() { _ = mp.Shutdown(context.WithoutCancel(t.Context())) })

		var unregistered atomic.Bool
		otel.SetMeterProvider(&spyMeterProvider{
			MeterProvider: mp,
			onUnregister:  func() { unregistered.Store(true) },
		})

		var poolRef *pgxpool.Pool
		t.Cleanup(func() {
			if poolRef != nil {
				poolRef.Close()
			}
		})
		err := worker.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef = pool
			return fmt.Errorf("stuck handler: %w", worker.ErrDrainTimeout)
		})
		if !errors.Is(err, worker.ErrDrainTimeout) {
			t.Fatalf("Run returned %v, want ErrDrainTimeout", err)
		}
		if poolRef == nil || postgrestest.IsClosedPool(t.Context(), poolRef) {
			t.Fatal("pool was closed despite ErrDrainTimeout")
		}
		if unregistered.Load() {
			t.Fatal("pool metric registration was unregistered on ErrDrainTimeout")
		}
		if after := collectPoolMetricNames(t, reader); !after["db_pool_connections"] {
			t.Fatalf("expected pool metrics to remain active on ErrDrainTimeout, got %v", after)
		}

		isolateTelemetry(t)
		var ignoreExports, sawExport atomic.Bool
		endpoint, collectorCA := startCollector(t, func(w http.ResponseWriter, r *http.Request) {
			if !ignoreExports.Load() {
				sawExport.Store(true)
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		})
		telOpts := opts
		telOpts.Telemetry = &telemetry.Config{
			Enabled: true, Endpoint: endpoint, CAFile: collectorCA, SampleRatio: 1, ExportIntervalMillis: 60000,
		}
		var telPool *pgxpool.Pool
		err = worker.Run(t.Context(), telOpts, func(ctx context.Context, pool *pgxpool.Pool) error {
			telPool = pool
			emitProbeTelemetry(ctx)
			return worker.ErrDrainTimeout
		})
		if telPool != nil {
			t.Cleanup(telPool.Close)
		}
		tp, telMP := otel.GetTracerProvider(), otel.GetMeterProvider()
		t.Cleanup(func() {
			ignoreExports.Store(true)
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
			defer cancel()
			if sdkTP, ok := tp.(*sdktrace.TracerProvider); ok {
				_ = sdkTP.Shutdown(shutdownCtx)
			}
			if sdkMP, ok := telMP.(*sdkmetric.MeterProvider); ok {
				_ = sdkMP.Shutdown(shutdownCtx)
			}
		})
		if !errors.Is(err, worker.ErrDrainTimeout) || telPool == nil || postgrestest.IsClosedPool(t.Context(), telPool) {
			t.Fatalf("drain timeout with telemetry returned %v, closed=%t", err, telPool != nil && postgrestest.IsClosedPool(t.Context(), telPool))
		}
		if sawExport.Load() {
			t.Fatal("telemetry shutdown flushed on ErrDrainTimeout")
		}
	})

	t.Run("rejects_nil_run_and_canceled_context", func(t *testing.T) {
		if err := worker.Run(t.Context(), opts, nil); !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("nil run returned %v, want ErrAssembly", err)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := worker.Run(canceled, opts, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("run entered on canceled context")
			return nil
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Run returned %v, want context.Canceled", err)
		}
	})

	t.Run("distinguishes_internal_startup_timeout_from_parent_deadline", func(t *testing.T) {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			for {
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				wg.Go(func() {
					<-stop
					_ = conn.Close()
				})
			}
		})
		t.Cleanup(func() {
			close(stop)
			_ = ln.Close()
			wg.Wait()
		})

		stalled := fix
		stalled.Address = ln.Addr().String()
		stalledOpts := worker.Options{
			Owner:          "orders",
			ServiceName:    "orders-worker",
			Postgres:       stalled.Config("orders", "orders_worker"),
			StartupTimeout: 50 * time.Millisecond,
		}
		err = worker.Run(t.Context(), stalledOpts, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("run entered despite stalled postgres")
			return nil
		})
		if !errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("internal startup timeout = %v, want ErrStartupTimeout", err)
		}

		parent, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		stalledOpts.StartupTimeout = 2 * time.Second
		err = worker.Run(parent, stalledOpts, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("run entered despite parent deadline")
			return nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, worker.ErrStartupTimeout) {
			t.Fatalf("parent deadline = %v, want context.DeadlineExceeded", err)
		}

		closedLn, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		refusedAddr := closedLn.Addr().String()
		if err := closedLn.Close(); err != nil {
			t.Fatal(err)
		}
		refusedFix := fix
		refusedFix.Address = refusedAddr
		refusedOpts := worker.Options{
			Owner:          "orders",
			ServiceName:    "orders-worker",
			Postgres:       refusedFix.Config("orders", "orders_worker"),
			StartupTimeout: 2 * time.Second,
		}
		err = worker.Run(t.Context(), refusedOpts, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("run entered despite unreachable postgres ping")
			return nil
		})
		if err == nil || errors.Is(err, worker.ErrStartupTimeout) {
			t.Fatalf("unreachable ping = %v, want immediate startup failure", err)
		}
	})

	t.Run("rejects_invalid_telemetry_and_postgres_config", func(t *testing.T) {
		badTel := opts
		badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
		if err := worker.Run(t.Context(), badTel, func(context.Context, *pgxpool.Pool) error { return nil }); !errors.Is(err, worker.ErrConfig) || !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid telemetry = %v, want worker.ErrConfig + telemetry.ErrConfig", err)
		}
		badPG := opts
		badPG.Postgres = postgres.Config{}
		before := otel.GetTracerProvider()
		if err := worker.Run(t.Context(), badPG, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("started without database configuration")
			return nil
		}); !errors.Is(err, worker.ErrConfig) || !errors.Is(err, postgres.ErrConfig) || otel.GetTracerProvider() != before {
			t.Fatalf("invalid postgres = %v, tracer replaced=%t", err, otel.GetTracerProvider() != before)
		}
	})
}

func TestIdentityAndReportFailure(t *testing.T) {
	if !worker.ValidIdentity("orders", "orders-worker") ||
		worker.ValidIdentity("", "orders-worker") ||
		worker.ValidIdentity(" orders", "orders-worker") ||
		worker.ValidIdentity("orders", "bad name") {
		t.Fatal("unexpected ValidIdentity result")
	}
	if got := worker.CommandLabel("orders-jobs", "fallback"); got != "orders jobs" {
		t.Fatalf("CommandLabel valid = %q, want %q", got, "orders jobs")
	}
	if got := worker.CommandLabel("bad name", "fallback"); got != "fallback" {
		t.Fatalf("CommandLabel invalid = %q, want %q", got, "fallback")
	}

	var buf bytes.Buffer
	if code := worker.ReportFailure(&buf, "orders jobs", nil, func(error) string { return "unused" }); code != 0 || buf.Len() != 0 {
		t.Fatalf("nil err got code=%d buf=%q", code, buf.String())
	}
	code := worker.ReportFailure(&buf, "orders jobs", errors.New("raw secret"), func(error) string { return "job_startup_failed" })
	if code != 1 || buf.String() != "orders jobs failed job_startup_failed\n" {
		t.Fatalf("error got code=%d buf=%q", code, buf.String())
	}
	buf.Reset()
	startupErr := &proc.StartupError{Primary: worker.ErrStartup, Cleanup: proc.ErrCleanup}
	code = worker.ReportFailure(&buf, "orders jobs", startupErr, func(err error) string {
		if errors.Is(err, proc.ErrCleanup) {
			return "cleanup_failed"
		}
		return "startup_failed"
	})
	if code != 1 || buf.String() != "orders jobs failed startup_failed cleanup=cleanup_failed\n" {
		t.Fatalf("startup error got code=%d buf=%q", code, buf.String())
	}
	buf.Reset()
	reasons := worker.StartupReasons{}
	partialErr := &proc.StartupError{Primary: worker.ErrStartupTimeout}
	code = worker.ReportFailure(&buf, "orders jobs", partialErr, reasons.Reason)
	if code != 1 || buf.String() != "orders jobs failed startup_timeout\n" {
		t.Fatalf("partial startup error got code=%d buf=%q", code, buf.String())
	}
	buf.Reset()
	var nilStartup *proc.StartupError
	code = worker.ReportFailure(&buf, "orders jobs", nilStartup, reasons.Reason)
	if code != 1 || buf.String() != "orders jobs failed worker_startup_failed\n" {
		t.Fatalf("typed-nil startup error got code=%d buf=%q", code, buf.String())
	}
}

func TestRunLogsProcessRuntimeOnlyAfterStartup(t *testing.T) {
	isolateTelemetry(t)
	logs := oteltest.CaptureLogs(t)

	fix := postgrestest.WriteFixture(t, "worker-runtime-log-canary\n")
	opts := offlineWorker(fix)

	denied := opts
	denied.CheckAccess = func(context.Context, *pgxpool.Pool) error {
		return errors.New("access_denied")
	}
	if err := worker.Run(t.Context(), denied, func(context.Context, *pgxpool.Pool) error {
		t.Fatal("run entered after failed CheckAccess")
		return nil
	}); err == nil {
		t.Fatal("expected CheckAccess error")
	}
	if strings.Contains(logs.String(), `"process_runtime"`) {
		t.Fatalf("failed CheckAccess emitted process_runtime log: %s", logs.String())
	}

	if err := worker.Run(t.Context(), opts, func(context.Context, *pgxpool.Pool) error {
		return nil
	}); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, `"msg":"process_runtime"`) || !strings.Contains(out, `"role":"worker"`) {
		t.Fatalf("missing process_runtime worker log: %s", out)
	}
}

func TestCanceledPreparationKeepsFailureAndReleasesResources(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	refused := errors.New("invalid provider credentials")
	closed := false
	err := worker.RunManaged(ctx, worker.Options{}, func(_ context.Context, life *proc.Scope) (worker.Assemble, error) {
		if err := life.OwnClose(func() { closed = true }); err != nil {
			return nil, err
		}
		cancel()
		return nil, refused
	})
	if !errors.Is(err, refused) || !errors.Is(err, context.Canceled) || !closed {
		t.Fatalf("startup = %v, closed = %v", err, closed)
	}
}

func TestDependencyInterruptionIsNotWorkerCancellation(t *testing.T) {
	for _, cause := range []error{
		context.Canceled,
		context.DeadlineExceeded,
		errors.Join(context.Canceled, context.DeadlineExceeded),
	} {
		err := worker.RunManaged(t.Context(), worker.Options{}, func(context.Context, *proc.Scope) (worker.Assemble, error) {
			return nil, cause
		})
		if !errors.Is(err, worker.ErrStartup) || errors.Is(err, worker.ErrStartupTimeout) ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("dependency returned %v while startup was active, got %v", cause, err)
		}
	}
}

func TestStartupTimeoutKeepsPreparationFailure(t *testing.T) {
	refused := postgres.ErrTarget
	err := worker.RunManaged(t.Context(), worker.Options{StartupTimeout: time.Second}, func(context.Context, *proc.Scope) (worker.Assemble, error) {
		return nil, refused
	})
	if !errors.Is(err, refused) || errors.Is(err, worker.ErrStartup) {
		t.Fatalf("active refusal = %v, want refused without ErrStartup", err)
	}
	synctest.Test(t, func(t *testing.T) {
		err := worker.RunManaged(t.Context(), worker.Options{StartupTimeout: time.Second}, func(startup context.Context, _ *proc.Scope) (worker.Assemble, error) {
			<-startup.Done()
			return nil, errors.Join(refused, startup.Err())
		})
		if !errors.Is(err, refused) || !errors.Is(err, worker.ErrStartupTimeout) {
			t.Fatalf("joined refusal lost at deadline: %v", err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		err := worker.RunManaged(t.Context(), worker.Options{StartupTimeout: time.Second}, func(startup context.Context, _ *proc.Scope) (worker.Assemble, error) {
			<-startup.Done()
			return nil, refused
		})
		if !errors.Is(err, refused) || !errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timed out refusal = %v, want refused + ErrStartupTimeout", err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		err := worker.RunManaged(t.Context(), worker.Options{StartupTimeout: time.Second}, func(startup context.Context, _ *proc.Scope) (worker.Assemble, error) {
			<-startup.Done()
			return nil, errors.Join(context.Canceled, startup.Err())
		})
		if !errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("mixed context errors at deadline = %v, want ErrStartupTimeout without raw context errors", err)
		}
	})
}

func TestExpiredStartupBudgetRefusesPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := postgrestest.UnreachablePool(t)
		ctx := worker.WithStartupBudget(t.Context(), time.Second)
		startup, cancel := worker.StartupContext(ctx)
		defer cancel()
		<-startup.Done()

		err := worker.RunManaged(ctx, worker.Options{}, func(context.Context, *proc.Scope) (worker.Assemble, error) {
			t.Error("prepared resources after the startup deadline")
			return nil, nil
		})
		if !errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("managed startup = %v", err)
		}
		err = worker.RunWithPool(ctx, pool, func(context.Context, *pgxpool.Pool, *proc.Scope) (worker.Launch, error) {
			t.Error("assembled worker after the startup deadline")
			return nil, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || postgrestest.IsClosedPool(ctx, pool) {
			t.Errorf("borrowed startup = %v", err)
		}
	})
}

func TestBorrowedLaunchSharesStartupBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := postgrestest.UnreachablePool(t)
		err := worker.RunWithPool(t.Context(), pool, func(startup context.Context, _ *pgxpool.Pool, _ *proc.Scope) (worker.Launch, error) {
			first, _ := startup.Deadline()
			<-time.After(time.Second)
			return func(ctx context.Context, started func()) error {
				stage, cancel := worker.StartupContext(ctx)
				defer cancel()
				if deadline, ok := stage.Deadline(); !ok || !deadline.Equal(first) {
					t.Fatalf("launch deadline %v, want %v", deadline, first)
				}
				started()
				return ctx.Err()
			}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestBorrowedPoolKeepsAssemblyFailureOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	refused := errors.New("schema mismatch")
	pool := postgrestest.UnreachablePool(t)
	err := worker.RunWithPool(ctx, pool, func(context.Context, *pgxpool.Pool, *proc.Scope) (worker.Launch, error) {
		cancel()
		return nil, refused
	})
	if !errors.Is(err, refused) || !errors.Is(err, context.Canceled) || postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("borrowed pool startup = %v", err)
	}
}

func TestBorrowedWorkerKeepsFileUntilChildStops(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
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
	err = worker.RunWithPool(t.Context(), pool, func(startup context.Context, _ *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
		stopping = life.Stopping()
		if err := life.OwnCloser(spool); err != nil {
			return nil, err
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
		return nil, fmt.Errorf("open printer: %w", err)
	})
	close(resume)
	if !errors.Is(err, refused) || !errors.Is(err, pending) || !errors.Is(err, proc.ErrDrain) {
		t.Fatalf("worker startup = %v", err)
	}
	select {
	case <-stopping:
	default:
		t.Error("missing stop signal")
	}
	if err := <-written; err != nil {
		t.Errorf("last write after startup failure: %v", err)
	}
	if postgrestest.IsClosedPool(t.Context(), pool) {
		t.Error("worker closed the borrowed pool")
	}
}

func TestStartupAccessPanicRefusesLaunchAndClosesResources(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
	released := 0
	err := worker.RunWithPool(t.Context(), pool, func(_ context.Context, _ *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
		if err := life.OwnClose(func() { released++ }); err != nil {
			return nil, err
		}
		if err := life.Require(func(context.Context) error { panic("private-canary") }); err != nil {
			return nil, err
		}
		return func(context.Context, func()) error {
			t.Fatal("worker launched after access check panic")
			return nil
		}, nil
	})
	poolClosed := postgrestest.IsClosedPool(t.Context(), pool)
	if !errors.Is(err, proc.ErrAssembly) || err.Error() != "assembly_failed" || released != 1 || poolClosed {
		t.Fatalf("startup = %v, releases = %d, borrowed pool closed = %t", err, released, poolClosed)
	}
}

func TestManagedStartupAndCleanup(t *testing.T) {
	isolateTelemetry(t)
	fix := postgrestest.WriteFixture(t, "valid-test-password\n")
	for _, step := range []string{"prepare", "access", "assemble", "run", "drain"} {
		t.Run(step, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			var deadline time.Time
			var pool *pgxpool.Pool
			var closed, checked, ran bool
			failed := errors.New("fail")
			opts := worker.Options{
				Owner: "orders", ServiceName: "orders-jobs", Postgres: fix.Config("orders", "orders_worker"),
				CheckAccess: func(ctx context.Context, p *pgxpool.Pool) error {
					pool = p
					if d, ok := ctx.Deadline(); !ok || !d.Equal(deadline) {
						t.Error("access deadline changed")
					}
					if step == "access" {
						return failed
					}
					return nil
				},
			}
			assemble := func(ctx context.Context, p *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
				if d, ok := ctx.Deadline(); !ok || !d.Equal(deadline) || p != pool {
					t.Error("assembly outside startup")
				}
				if step == "assemble" {
					return nil, failed
				}
				if err := life.Require(func(context.Context) error { checked = true; return nil }); err != nil {
					return nil, err
				}
				return func(_ context.Context, started func()) error {
					started()
					if !errors.Is(ctx.Err(), context.Canceled) {
						t.Error("assembly context still active after launch")
					}
					ran = true
					if !checked {
						t.Error("admitted before dependencies")
					}
					if step == "drain" {
						return worker.ErrDrainTimeout
					}
					select {
					case <-life.Stopping():
						t.Fatal("startup completion stopped the worker")
					default:
					}
					cancel()
					select {
					case <-life.Stopping():
					case <-time.After(time.Second):
						t.Fatal("resources did not receive cancellation during launch")
					}
					return failed
				}, nil
			}
			err := worker.RunManaged(parent, opts, func(ctx context.Context, life *proc.Scope) (worker.Assemble, error) {
				deadline, _ = ctx.Deadline()
				if err := life.OnClose(func(ctx context.Context) error {
					if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
						t.Error("missing cleanup budget")
					}
					if pool != nil && postgrestest.IsClosedPool(ctx, pool) {
						t.Error("pool closed before clients")
					}
					closed = true
					return nil
				}); err != nil {
					return nil, err
				}
				if step == "prepare" {
					return nil, failed
				}
				return assemble, nil
			})
			if step == "drain" {
				defer pool.Close()
				if !errors.Is(err, worker.ErrDrainTimeout) || closed || postgrestest.IsClosedPool(t.Context(), pool) {
					t.Fatalf("drain error %v closed %t", err, closed)
				}
			} else if !errors.Is(err, failed) || !closed || ran != (step == "run") || (pool != nil && !postgrestest.IsClosedPool(t.Context(), pool)) {
				t.Fatalf("error %v closed %t ran %t", err, closed, ran)
			}
		})
	}
}

func TestLaunchConfirmation(t *testing.T) {
	isolateTelemetry(t)
	opts := offlineWorker(postgrestest.WriteFixture(t, "valid-test-password\n"))
	for _, tc := range []struct {
		name     string
		count    int
		borrowed bool
		drain    error
		wantLogs int
	}{
		{name: "missing"},
		{name: "once", count: 1, wantLogs: 1},
		{name: "twice", count: 2, wantLogs: 1},
		{name: "twice_and_drain_timeout", count: 2, drain: worker.ErrDrainTimeout, wantLogs: 1},
		{name: "borrowed_missing", borrowed: true},
		{name: "borrowed_once", count: 1, borrowed: true},
		{name: "borrowed_twice", count: 2, borrowed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := oteltest.CaptureLogs(t)
			var pool *pgxpool.Pool
			assemble := func(_ context.Context, p *pgxpool.Pool, _ *proc.Scope) (worker.Launch, error) {
				pool = p
				t.Cleanup(p.Close)
				return func(_ context.Context, started func()) error {
					for range tc.count {
						started()
					}
					return tc.drain
				}, nil
			}
			var err error
			if tc.borrowed {
				err = worker.RunWithPool(t.Context(), postgrestest.UnreachablePool(t), assemble)
			} else {
				err = worker.RunManaged(t.Context(), opts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
					return assemble, nil
				})
			}
			if tc.count == 1 && err != nil || tc.count != 1 && !errors.Is(err, configerr.ErrAssembly) ||
				tc.drain != nil && !errors.Is(err, tc.drain) {
				t.Errorf("launch returned %v", err)
			}
			if got := strings.Count(logs.String(), `"msg":"process_runtime"`); got != tc.wantLogs {
				t.Errorf("got %d runtime events, want %d", got, tc.wantLogs)
			}
			if pool == nil || postgrestest.IsClosedPool(t.Context(), pool) != (!tc.borrowed && tc.drain == nil) {
				t.Error("unexpected pool ownership after launch")
			}
		})
	}
}

func TestManagedLaunchCancelledBeforeStartup(t *testing.T) {
	isolateTelemetry(t)
	opts := offlineWorker(postgrestest.WriteFixture(t, "valid-test-password\n"))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := worker.RunManaged(ctx, opts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
		return func(context.Context, *pgxpool.Pool, *proc.Scope) (worker.Launch, error) {
			return func(context.Context, func()) error {
				cancel()
				return nil
			}, nil
		}, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled startup returned %v", err)
	}
}

func TestManagedLaunchBeforeStartedClassifiesStartupErrors(t *testing.T) {
	isolateTelemetry(t)
	opts := offlineWorker(postgrestest.WriteFixture(t, "valid-test-password\n"))

	t.Run("dependency_context_error_while_active_becomes_startup_error", func(t *testing.T) {
		for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
			err := worker.RunManaged(t.Context(), opts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
				return func(context.Context, *pgxpool.Pool, *proc.Scope) (worker.Launch, error) {
					return func(context.Context, func()) error { return cause }, nil
				}, nil
			})
			if !errors.Is(err, worker.ErrStartup) || errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, cause) {
				t.Errorf("launch returned %v while active, got %v", cause, err)
			}
		}
	})

	t.Run("internal_startup_timeout_does_not_leak_deadline_exceeded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			timedOpts := opts
			timedOpts.StartupTimeout = time.Second
			err := worker.RunManaged(t.Context(), timedOpts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
				return func(startup context.Context, _ *pgxpool.Pool, _ *proc.Scope) (worker.Launch, error) {
					return func(context.Context, func()) error {
						<-startup.Done()
						return startup.Err()
					}, nil
				}, nil
			})
			if !errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("internal launch timeout = %v, want ErrStartupTimeout without DeadlineExceeded", err)
			}
		})
	})

	t.Run("internal_startup_timeout_preserves_domain_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			timedOpts := opts
			timedOpts.StartupTimeout = time.Second
			refused := errors.New("broker unavailable")
			err := worker.RunManaged(t.Context(), timedOpts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
				return func(startup context.Context, _ *pgxpool.Pool, _ *proc.Scope) (worker.Launch, error) {
					return func(context.Context, func()) error {
						<-startup.Done()
						return refused
					}, nil
				}, nil
			})
			if !errors.Is(err, refused) || !errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("timed out refusal = %v, want refused + ErrStartupTimeout", err)
			}
		})
	})

	t.Run("parent_cancel_preserves_domain_failure", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		refused := errors.New("broker unavailable")
		err := worker.RunManaged(ctx, opts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
			return func(context.Context, *pgxpool.Pool, *proc.Scope) (worker.Launch, error) {
				return func(context.Context, func()) error {
					cancel()
					return refused
				}, nil
			}, nil
		})
		if !errors.Is(err, refused) || !errors.Is(err, context.Canceled) {
			t.Fatalf("parent cancel with refusal = %v, want refused + context.Canceled", err)
		}
	})
}

func TestManagedCleanupFailurePreservesLaunchPhase(t *testing.T) {
	isolateTelemetry(t)
	fix := postgrestest.WriteFixture(t, "valid-test-password\n")
	opts := offlineWorker(fix)
	launchErr := errors.New("launch failed")
	closeErr := errors.New("close failed")
	for _, tc := range []struct {
		name     string
		started  bool
		borrowed bool
	}{
		{name: "startup"},
		{name: "running", started: true},
		{name: "borrowed_startup", borrowed: true},
		{name: "borrowed_running", borrowed: true, started: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pool *pgxpool.Pool
			assemble := func(_ context.Context, p *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
				pool = p
				t.Cleanup(p.Close)
				if err := life.OnClose(func(context.Context) error { return closeErr }); err != nil {
					return nil, err
				}
				return func(_ context.Context, started func()) error {
					if tc.started {
						started()
					}
					return launchErr
				}, nil
			}
			var err error
			if tc.borrowed {
				err = worker.RunWithPool(t.Context(), postgrestest.UnreachablePool(t), assemble)
			} else {
				err = worker.RunManaged(t.Context(), opts, func(context.Context, *proc.Scope) (worker.Assemble, error) {
					return assemble, nil
				})
			}
			if !errors.Is(err, launchErr) || !errors.Is(err, closeErr) || !errors.Is(err, proc.ErrCleanup) {
				t.Fatalf("expected launch and cleanup errors, got %v", err)
			}
			if errors.Is(err, worker.ErrStartupTimeout) {
				t.Fatalf("launch failure reported as a startup timeout: %v", err)
			}
			failure, startup := errors.AsType[*proc.StartupError](err)
			if startup == tc.started || startup && (!errors.Is(failure.Primary, launchErr) || !errors.Is(failure.Cleanup, closeErr)) {
				t.Fatalf("unexpected startup error: %v", err)
			}
			if pool == nil || postgrestest.IsClosedPool(t.Context(), pool) == tc.borrowed {
				t.Fatal("cleanup violated pool ownership")
			}
		})
	}
}

func TestWorkerTelemetryAndPoolMetricsLifecycle(t *testing.T) {
	fix := postgrestest.WriteFixture(t, "worker-secret-pass-canary\n")

	t.Run("unregisters_pool_metrics_before_close", func(t *testing.T) {
		accessDenied := errors.New("access_denied")
		for _, tc := range []struct {
			name       string
			startupErr error
			runErr     error
		}{
			{name: "normal_return"},
			{name: "startup_error", startupErr: accessDenied},
		} {
			t.Run(tc.name, func(t *testing.T) {
				isolateTelemetry(t)
				reader := sdkmetric.NewManualReader()
				mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
				t.Cleanup(func() { _ = mp.Shutdown(context.WithoutCancel(t.Context())) })

				var poolRef *pgxpool.Pool
				unregistered := false
				otel.SetMeterProvider(&spyMeterProvider{
					MeterProvider: mp,
					onUnregister: func() {
						unregistered = true
						if poolRef == nil || postgrestest.IsClosedPool(t.Context(), poolRef) {
							t.Error("pool must remain open until observation stops")
						}
					},
				})

				var observedDuringRun map[string]bool
				observe := func(pool *pgxpool.Pool) {
					poolRef = pool
					observedDuringRun = collectPoolMetricNames(t, reader)
				}
				opts := offlineWorker(fix)
				opts.CheckAccess = func(_ context.Context, pool *pgxpool.Pool) error {
					if tc.startupErr != nil {
						observe(pool)
					}
					return tc.startupErr
				}
				err := worker.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) error {
					if tc.startupErr != nil {
						t.Fatal("run entered despite startup failure")
					}
					observe(pool)
					return tc.runErr
				})
				wantErr := tc.runErr
				if tc.startupErr != nil {
					wantErr = tc.startupErr
				}
				if !errors.Is(err, wantErr) || !unregistered {
					t.Fatalf("Run = %v (want %v), unregistered = %t", err, wantErr, unregistered)
				}
				for _, wantMetric := range []string{"db_pool_connections", "db_pool_acquire_canceled_total", "db_pool_empty_wait_seconds_total"} {
					if !observedDuringRun[wantMetric] {
						t.Fatalf("missing pool metric %s during run (got %v)", wantMetric, observedDuringRun)
					}
				}
				if poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef) {
					t.Fatal("pool was not closed on exit")
				}
				if after := collectPoolMetricNames(t, reader); len(after) != 0 {
					t.Fatalf("pool metrics still emitted after Run: %v", after)
				}
			})
		}
	})

	t.Run("telemetry_flushes_before_pool_close", func(t *testing.T) {
		accessDenied := errors.New("access_denied")
		for _, tc := range []struct {
			name       string
			startupErr error
		}{
			{name: "after_run_cancellation"},
			{name: "after_startup_access_failure", startupErr: accessDenied},
		} {
			t.Run(tc.name, func(t *testing.T) {
				isolateTelemetry(t)
				var poolRef atomic.Pointer[pgxpool.Pool]
				var sawTraces, sawMetrics, sawPoolMetric atomic.Bool
				endpoint, collectorCA := startCollector(t, func(w http.ResponseWriter, r *http.Request) {
					if pool := poolRef.Load(); pool == nil || postgrestest.IsClosedPool(r.Context(), pool) {
						t.Errorf("pool unavailable during %s export", r.URL.Path)
					}
					var reader io.Reader = r.Body
					if r.Header.Get("Content-Encoding") == "gzip" {
						gz, err := gzip.NewReader(r.Body)
						if err != nil {
							t.Error(err)
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						defer gz.Close()
						reader = gz
					}
					body, err := io.ReadAll(reader)
					if err != nil || len(body) == 0 {
						t.Errorf("missing shutdown payload for %s: %v", r.URL.Path, err)
					}
					if bytes.Contains(body, []byte("worker-secret-pass-canary")) {
						t.Errorf("%s payload leaked worker password canary", r.URL.Path)
					}
					switch r.URL.Path {
					case "/v1/traces":
						sawTraces.Store(true)
					case "/v1/metrics":
						var req colmetricspb.ExportMetricsServiceRequest
						if err := proto.Unmarshal(body, &req); err != nil {
							t.Errorf("decode metric export: %v", err)
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						for _, rm := range req.GetResourceMetrics() {
							for _, sm := range rm.GetScopeMetrics() {
								for _, m := range sm.GetMetrics() {
									if m.GetName() == "db_pool_connections" && len(m.GetGauge().GetDataPoints()) != 0 {
										sawPoolMetric.Store(true)
									}
								}
							}
						}
						sawMetrics.Store(true)
					}
					w.WriteHeader(http.StatusOK)
				})

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				opts := offlineWorker(fix)
				opts.Telemetry = &telemetry.Config{
					Enabled: true, Endpoint: endpoint, CAFile: collectorCA, SampleRatio: 1, ExportIntervalMillis: 60000,
				}
				opts.CheckAccess = func(ctx context.Context, pool *pgxpool.Pool) error {
					if tc.startupErr != nil {
						poolRef.Store(pool)
						emitProbeTelemetry(ctx)
					}
					return tc.startupErr
				}
				err := worker.Run(ctx, opts, func(ctx context.Context, pool *pgxpool.Pool) error {
					if tc.startupErr != nil {
						t.Fatal("run entered despite startup failure")
					}
					defer func() {
						poolRef.Store(pool)
						emitProbeTelemetry(ctx)
					}()
					cancel()
					return nil
				})
				if !errors.Is(err, tc.startupErr) {
					t.Fatalf("Run = %v, want %v", err, tc.startupErr)
				}
				if !sawTraces.Load() || !sawMetrics.Load() || !sawPoolMetric.Load() {
					t.Fatalf("missing shutdown export: traces=%t metrics=%t poolMetric=%t", sawTraces.Load(), sawMetrics.Load(), sawPoolMetric.Load())
				}
				if pool := poolRef.Load(); pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
					t.Error("pool remained open after Run")
				}
			})
		}
	})

	t.Run("blackhole_collector_bounds_shutdown_and_redacts_endpoint", func(t *testing.T) {
		accessDenied := errors.New("access_denied")
		for _, tc := range []struct {
			name        string
			missingPass bool
			wantErr     error
		}{
			{name: "partial_init_postgres_error", missingPass: true, wantErr: postgres.ErrConfig},
			{name: "run_error", wantErr: accessDenied},
		} {
			t.Run(tc.name, func(t *testing.T) {
				isolateTelemetry(t)
				logs := oteltest.CaptureLogs(t)
				done := t.Context().Done()
				endpoint, collectorCA := startCollector(t, func(http.ResponseWriter, *http.Request) {
					<-done
				})
				opts := offlineWorker(fix)
				if tc.missingPass {
					opts.Postgres.PasswordFile = filepath.Join(t.TempDir(), "missing-password")
				}
				opts.Telemetry = &telemetry.Config{
					Enabled: true, Endpoint: endpoint, CAFile: collectorCA, SampleRatio: 1, ExportIntervalMillis: 100,
				}
				var poolRef *pgxpool.Pool
				start := time.Now()
				err := worker.Run(t.Context(), opts, func(ctx context.Context, pool *pgxpool.Pool) error {
					if tc.missingPass {
						t.Fatal("run entered despite invalid postgres config")
					}
					poolRef = pool
					emitProbeTelemetry(ctx)
					return accessDenied
				})
				elapsed := time.Since(start)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Run = %v, want %v", err, tc.wantErr)
				}
				if !tc.missingPass && (poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef)) {
					t.Fatal("pool was not closed after run failure")
				}
				if elapsed > 1500*time.Millisecond {
					t.Fatalf("telemetry shutdown was not bounded: %v", elapsed)
				}
				out := logs.String()
				if strings.Contains(out, endpoint) || strings.Contains(out, "127.0.0.1") {
					t.Fatalf("logs leaked collector endpoint: %s", out)
				}
			})
		}
	})
}
