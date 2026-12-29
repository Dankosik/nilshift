package worker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
)

func isolateTelemetry(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	otel.SetMeterProvider(noop.NewMeterProvider())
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

	t.Run("drain_timeout_skips_blocking_pool_close", func(t *testing.T) {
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
	})

	t.Run("rejects_invalid_telemetry_and_postgres_config", func(t *testing.T) {
		badTel := opts
		badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
		if err := worker.Run(t.Context(), badTel, func(context.Context, *pgxpool.Pool) error { return nil }); !errors.Is(err, worker.ErrConfig) || !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid telemetry = %v, want worker.ErrConfig + telemetry.ErrConfig", err)
		}
		badPG := opts
		badPG.Postgres = postgres.Config{}
		if err := worker.Run(t.Context(), badPG, func(context.Context, *pgxpool.Pool) error { return nil }); !errors.Is(err, worker.ErrConfig) || !errors.Is(err, postgres.ErrConfig) {
			t.Fatalf("invalid postgres = %v, want worker.ErrConfig + postgres.ErrConfig", err)
		}
	})
}

func TestReportFailure(t *testing.T) {
	var buf bytes.Buffer
	if code := worker.ReportFailure(&buf, "orders jobs", nil, func(error) string { return "unused" }); code != 0 || buf.Len() != 0 {
		t.Fatalf("nil err got code=%d buf=%q", code, buf.String())
	}
	code := worker.ReportFailure(&buf, "orders jobs", errors.New("raw secret"), func(error) string { return "job_startup_failed" })
	if code != 1 || buf.String() != "orders jobs failed job_startup_failed\n" {
		t.Fatalf("error got code=%d buf=%q", code, buf.String())
	}
}

func TestRunLogsProcessRuntimeOnlyAfterStartup(t *testing.T) {
	isolateTelemetry(t)
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(service.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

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
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		err := worker.RunManaged(t.Context(), worker.Options{}, func(context.Context, *proc.Scope) (worker.Assemble, error) {
			return nil, cause
		})
		if !errors.Is(err, worker.ErrStartup) || errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, cause) {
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
