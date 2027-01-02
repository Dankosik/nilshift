package jobs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/worker"
)

type args struct{}

func (args) Kind() string { return "test_work_v1" }

type otherArgs struct{}

func (otherArgs) Kind() string { return "test_other_work_v1" }

type alternateArgs struct{}

func (alternateArgs) Kind() string { return "test_work_v1" }

type argsWithAlias struct{}

func (argsWithAlias) Kind() string          { return "test_alias_v2" }
func (argsWithAlias) KindAliases() []string { return []string{"test_work_v1"} }

type argsWithDupAlias struct{}

func (argsWithDupAlias) Kind() string          { return "test_dup_alias_v1" }
func (argsWithDupAlias) KindAliases() []string { return []string{"same_alias", "same_alias"} }

type argsWithHooks struct{}

func (argsWithHooks) Kind() string            { return "test_hooks_v1" }
func (argsWithHooks) Hooks() []rivertype.Hook { return nil }

type argsWithPlugins struct{}

func (argsWithPlugins) Kind() string                { return "test_plugins_v1" }
func (argsWithPlugins) Plugins() []rivertype.Plugin { return nil }

type nilReceiverWorker struct {
	river.WorkerDefaults[args]
}

func (*nilReceiverWorker) Work(context.Context, *river.Job[args]) error { return nil }

type failingValidatorWorker struct {
	river.WorkerDefaults[otherArgs]
}

func (failingValidatorWorker) Work(context.Context, *river.Job[otherArgs]) error { return nil }
func (failingValidatorWorker) ValidateWorker() error                             { return errors.New("bad worker") }

type invalidPeriodicArgs struct{}

func (invalidPeriodicArgs) Kind() string { return "invalid_schedule" }
func (invalidPeriodicArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: "remote", Priority: 5}
}

type invalidRetryArgs struct{}

func (invalidRetryArgs) Kind() string { return "invalid_retry" }
func (invalidRetryArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: "remote", MaxAttempts: -1}
}

type routedArgs struct{}

func (routedArgs) Kind() string                 { return "test_routed_v1" }
func (routedArgs) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "routed"} }

type remoteRoutedArgs struct{}

func (remoteRoutedArgs) Kind() string                 { return "test_remote_routed_v1" }
func (remoteRoutedArgs) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "remote"} }

type unroutedArgs struct{}

func (unroutedArgs) Kind() string                 { return "test_unrouted_v1" }
func (unroutedArgs) InsertOpts() river.InsertOpts { return river.InsertOpts{} }

func noopWork[T river.JobArgs]() river.Worker[T] {
	return river.WorkFunc(func(context.Context, *river.Job[T]) error { return nil })
}

func TestRegistryValidation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		withoutDef bool
		configure  func(*jobs.Registry)
		wantReason string
	}{
		{name: "plan_before_worker", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[args](r, "work")
		}},
		{name: "same_stop_budget", configure: func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.SetStopBudget(time.Second, 2*time.Second)
		}},
		{name: "zero_stop_budget_defaults", configure: func(r *jobs.Registry) {
			r.SetStopBudget(0, 0)
		}},
		{name: "shared_reserve", configure: func(r *jobs.Registry) {
			r.RequireDrainReserve(time.Second)
			r.SetStopBudget(time.Second, 2*time.Second)
			r.RequireDrainReserve(time.Second)
		}},
		{name: "local_confirmation_reserve", configure: func(r *jobs.Registry) {
			r.RequireLocalCompletion()
			r.RequireLocalCompletion()
			r.SetStopBudget(time.Second, 1250*time.Millisecond)
		}},
		{name: "matching_queue_max_workers", configure: func(r *jobs.Registry) {
			jobs.Register(r, "work", 1, noopWork[otherArgs]())
		}},
		{name: "periodic_consumer", configure: func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", time.Second)
		}},
		{name: "periodic_other_leader", configure: func(r *jobs.Registry) {
			jobs.RegisterPeriodic[otherArgs](r, "remote", time.Minute)
			jobs.DeclareKind[otherArgs](r, "remote")
		}},
		{name: "empty_registry", withoutDef: true, configure: func(*jobs.Registry) {}, wantReason: "empty_registry"},
		{name: "declared_only_without_queue", withoutDef: true, configure: func(r *jobs.Registry) {
			jobs.DeclareKind[args](r, "work")
		}, wantReason: "empty_registry"},
		{name: "missing_access_check", configure: func(r *jobs.Registry) {
			r.Require(nil)
		}, wantReason: "missing_access_check"},
		{name: "conflicting_stop_budget", configure: func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.SetStopBudget(time.Second, 3*time.Second)
		}, wantReason: "stop_budget_conflict"},
		{name: "invalid_drain_reserve", configure: func(r *jobs.Registry) {
			r.RequireDrainReserve(-time.Second)
		}, wantReason: "invalid_drain_reserve"},
		{name: "short_local_confirmation_reserve", configure: func(r *jobs.Registry) {
			r.RequireLocalCompletion()
			r.SetStopBudget(time.Second, 1249*time.Millisecond)
		}, wantReason: "invalid_stop_budget"},
		{name: "short_reserve_before_budget", configure: func(r *jobs.Registry) {
			r.RequireLocalCompletion()
			r.RequireDrainReserve(1500 * time.Millisecond)
			r.SetStopBudget(time.Second, 2*time.Second)
		}, wantReason: "invalid_stop_budget"},
		{name: "short_reserve_after_budget", configure: func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.RequireDrainReserve(1500 * time.Millisecond)
			r.RequireLocalCompletion()
		}, wantReason: "invalid_stop_budget"},
		{name: "equal_stop_budget", configure: func(r *jobs.Registry) {
			r.SetStopBudget(3*time.Second, 3*time.Second)
		}, wantReason: "invalid_stop_budget"},
		{name: "negative_soft_stop", configure: func(r *jobs.Registry) {
			r.SetStopBudget(-time.Second, 2*time.Second)
		}, wantReason: "invalid_stop_budget"},
		{name: "zero_soft_stop_with_drain", configure: func(r *jobs.Registry) {
			r.SetStopBudget(0, time.Second)
		}, wantReason: "invalid_stop_budget"},
		{name: "queue_concurrency_conflict", configure: func(r *jobs.Registry) {
			jobs.Register(r, "work", 2, noopWork[otherArgs]())
		}, wantReason: "queue_concurrency_conflict"},
		{name: "missing_queue_handler", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[otherArgs](r, "work")
		}, wantReason: "missing_queue_handler"},
		{name: "duplicate_worker", configure: func(r *jobs.Registry) {
			jobs.Register(r, "work", 1, noopWork[args]())
		}, wantReason: "duplicate_worker"},
		{name: "wrong_declared_queue", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[args](r, "remote")
		}, wantReason: "job_binding_conflict"},
		{name: "wrong_decoder", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[alternateArgs](r, "work")
		}, wantReason: "job_binding_conflict"},
		{name: "invalid_queue_name", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[otherArgs](r, "remote queue")
		}, wantReason: "invalid_queue"},
		{name: "alias_collision", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[argsWithAlias](r, "remote")
		}, wantReason: "invalid_worker_binding"},
		{name: "duplicate_alias_within_kind", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[argsWithDupAlias](r, "remote")
		}, wantReason: "invalid_worker_binding"},
		{name: "worker_validator_failure", configure: func(r *jobs.Registry) {
			jobs.Register(r, "other", 1, failingValidatorWorker{})
		}, wantReason: "invalid_worker"},
		{name: "job_args_with_hooks", withoutDef: true, configure: func(r *jobs.Registry) {
			jobs.Register(r, "work", 1, noopWork[argsWithHooks]())
		}, wantReason: "unsupported_job_extension"},
		{name: "job_args_with_plugins", withoutDef: true, configure: func(r *jobs.Registry) {
			jobs.Register(r, "work", 1, noopWork[argsWithPlugins]())
		}, wantReason: "unsupported_job_extension"},
		{name: "declared_args_with_hooks", configure: func(r *jobs.Registry) {
			jobs.DeclareKind[argsWithHooks](r, "remote")
		}, wantReason: "unsupported_job_extension"},
		{name: "untyped_nil_worker", withoutDef: true, configure: func(r *jobs.Registry) {
			jobs.Register[args](r, "work", 1, nil)
		}, wantReason: "missing_worker"},
		{name: "typed_nil_worker", withoutDef: true, configure: func(r *jobs.Registry) {
			var w *nilReceiverWorker
			jobs.Register(r, "work", 1, w)
		}, wantReason: "missing_worker"},
		{name: "periodic_invalid_priority", configure: func(r *jobs.Registry) {
			jobs.Periodic[invalidPeriodicArgs](r, time.Minute)
		}, wantReason: "invalid_periodic_binding"},
		{name: "periodic_invalid_max_attempts", configure: func(r *jobs.Registry) {
			jobs.Periodic[invalidRetryArgs](r, time.Minute)
		}, wantReason: "invalid_periodic_binding"},
		{name: "periodic_duplicate_schedule", configure: func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", time.Minute)
			jobs.RegisterPeriodic[args](r, "work", time.Hour)
		}, wantReason: "invalid_periodic_binding"},
		{name: "periodic_unknown_kind", configure: func(r *jobs.Registry) {
			jobs.RegisterPeriodic[otherArgs](r, "work", time.Minute)
		}, wantReason: "invalid_periodic_binding"},
		{name: "periodic_invalid_interval", configure: func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", time.Second-time.Nanosecond)
		}, wantReason: "invalid_periodic_binding"},
		{name: "periodic_wrong_queue", configure: func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "remote", time.Minute)
		}, wantReason: "invalid_periodic_binding"},
		{name: "periodic_wrong_decoder", configure: func(r *jobs.Registry) {
			jobs.RegisterPeriodic[alternateArgs](r, "work", time.Minute)
		}, wantReason: "invalid_periodic_binding"},
		{name: "first_error_preserved", withoutDef: true, configure: func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.SetStopBudget(time.Second, 3*time.Second)
			jobs.Register[args](r, "work", 1, nil)
		}, wantReason: "stop_budget_conflict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r jobs.Registry
			tc.configure(&r)
			if !tc.withoutDef {
				jobs.Register(&r, "work", 1, noopWork[args]())
			}
			err := r.Validate()
			if tc.wantReason == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Validate() = %v, want ErrRegistry", err)
			}
			if tc.wantReason != "empty_registry" && tc.wantReason != "invalid_periodic_binding" {
				want := "job_registry_invalid reason=" + tc.wantReason
				if got := jobs.StartupReason(err); got != want {
					t.Fatalf("StartupReason(%v) = %q, want %q", err, got, want)
				}
			}
		})
	}
}

func TestRoutedLocalRegistrationAndNilRegistrySafety(t *testing.T) {
	apply := func(context.Context, pgx.Tx, routedArgs) error { return nil }
	confirm := func(context.Context, pgx.Tx, routedArgs) (bool, error) { return true, nil }

	for _, reserve := range []time.Duration{249 * time.Millisecond, 250 * time.Millisecond} {
		r := jobs.NewRegistry()
		r.SetStopBudget(time.Second, time.Second+reserve)
		jobs.RegisterLocal(r, 1, apply, confirm)
		err := r.Validate()
		if reserve == 250*time.Millisecond {
			if err != nil {
				t.Fatalf("full confirmation reserve: %v", err)
			}
		} else if !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid reason=invalid_stop_budget" {
			t.Fatalf("insufficient confirmation reserve: %v", err)
		}
	}

	var nilReg *jobs.Registry
	nilReg.SetStopBudget(time.Second, 2*time.Second)
	nilReg.RequireAttemptGuard()
	nilReg.RequireLocalCompletion()
	jobs.Register(nilReg, "default", 1, noopWork[args]())
	jobs.DeclareKind[args](nilReg, "default")
	jobs.RegisterLocal(nilReg, 1, apply, confirm)
	if err := nilReg.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil Validate = %v, want ErrRegistry", err)
	}

	r := jobs.NewRegistry()
	jobs.Periodic[routedArgs](r, time.Minute)
	jobs.Declare[remoteRoutedArgs](r)
	jobs.RegisterLocal(r, 2, apply, confirm)
	if err := jobs.Run(t.Context(), nil, r); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("local jobs without a run pool: %v", err)
	}
	for range 2 {
		if err := r.Validate(); err != nil {
			t.Fatalf("routed plan Validate = %v", err)
		}
	}
	if scope := jobs.CompletedScopeFor[routedArgs](); scope != (jobs.CompletedScope{Queue: "routed", Kind: "test_routed_v1"}) {
		t.Fatalf("CompletedScopeFor = %+v", scope)
	}

	for _, tc := range []struct {
		name      string
		configure func(*jobs.Registry)
		want      string
	}{
		{"nil_apply", func(r *jobs.Registry) { jobs.RegisterLocal[routedArgs](r, 1, nil, confirm) }, "invalid_local_worker"},
		{"nil_confirm", func(r *jobs.Registry) { jobs.RegisterLocal[routedArgs](r, 1, apply, nil) }, "invalid_local_worker"},
		{"missing_routed_queue", func(r *jobs.Registry) {
			jobs.RegisterWorker(r, 1, noopWork[unroutedArgs]())
		}, "missing_queue"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := jobs.NewRegistry()
			tc.configure(reg)
			err := reg.Validate()
			if !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid reason="+tc.want {
				t.Fatalf("Validate = %v (%s), want reason=%s", err, jobs.StartupReason(err), tc.want)
			}
		})
	}
}

func TestStandaloneRegistration(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	var register jobs.Registration
	if r, err := register.Assemble(t.Context(), pool, nil); r != nil || !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("missing registration: %v, %v", r, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	refused := errors.New("source not configured")
	var problem error
	register = func(r *jobs.Registry, borrowed *pgxpool.Pool) error {
		if borrowed != pool {
			t.Fatal("expected the supplied pool")
		}
		jobs.Register(r, "work", 1, noopWork[args]())
		return problem
	}
	if r, err := register.Assemble(ctx, nil, nil); r != nil || !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("missing pool: %v, %v", r, err)
	}
	if r, err := register.Assemble(ctx, pool, nil); err != nil || r.Validate() != nil {
		t.Fatalf("standalone worker: %v, %v", r, err)
	}
	problem = refused
	if r, err := register.Assemble(ctx, pool, nil); r != nil || !errors.Is(err, refused) {
		t.Fatalf("partially registered worker: %v, %v", r, err)
	}
	problem = nil
	cancel()
	if r, err := register.Assemble(ctx, pool, nil); r != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled registration: %v, %v", r, err)
	}
}

func TestRunPrechecksReuseAndBorrowedPoolCleanup(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	if err := jobs.CheckBaseWorkerAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("nil worker pool returned %v", err)
	}

	var r jobs.Registry
	jobs.Register(&r, "default", 1, noopWork[args]())
	for range 2 {
		err := jobs.Run(t.Context(), pool, &r)
		if err == nil || errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_startup_failed" {
			t.Fatalf("Run reuse = %v (reason=%q), want startup failure", err, jobs.StartupReason(err))
		}
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := jobs.Run(canceled, nil, &r); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled Run = %v", err)
	}
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	if err := jobs.Run(expired, nil, &r); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired Run = %v", err)
	}

	borrowedPool := postgrestest.UnreachablePool(t)
	assemblyErr := errors.New("assembly stopped")
	closed := false
	err := (jobs.Runner{}).RunWithPool(t.Context(), borrowedPool, func(_ context.Context, got *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		if got != borrowedPool {
			t.Fatal("assembly got a different pool")
		}
		if err := life.OnClose(func(context.Context) error { closed = true; return nil }); err != nil {
			return nil, err
		}
		return nil, assemblyErr
	})
	if !errors.Is(err, assemblyErr) || !closed || postgrestest.IsClosedPool(t.Context(), borrowedPool) {
		t.Fatalf("RunWithPool = %v, closed=%t, expected borrowed pool open", err, closed)
	}
}

func TestStartupReasonAndPhasePrecedence(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"config", jobs.ErrConfig, "configuration_invalid component=worker"},
		{"worker_config", worker.ErrConfig, "configuration_invalid component=worker"},
		{"registry", jobs.ErrRegistry, "job_registry_invalid"},
		{"unknown_kind", jobs.ErrUnknownKind, "job_kind_unregistered, restore a worker with compatible job decoders and queue bindings before retrying"},
		{"access", jobs.ErrAccess, "job_access_check_failed"},
		{"drain_timeout", jobs.ErrDrainTimeout, "job_drain_timeout"},
		{"cleanup_timeout", proc.ErrCleanupTimeout, "cleanup_timeout"},
		{"cleanup_over_access", errors.Join(proc.ErrCleanup, jobs.ErrAccess), "cleanup_failed"},
		{"drain_over_cleanup_timeout", errors.Join(proc.ErrDrain, proc.ErrCleanupTimeout, jobs.ErrStartup), "resource_drain_failed"},
		{"drain_timeout_over_cleanup", errors.Join(jobs.ErrDrainTimeout, proc.ErrCleanup, jobs.ErrRegistry), "job_drain_timeout"},
		{"assembly", proc.ErrAssembly, "assembly_failed"},
		{"canceled", context.Canceled, "startup_canceled"},
		{"deadline", context.DeadlineExceeded, "startup_timeout"},
		{"unknown", errors.New("raw sql secret"), "job_startup_failed"},
	} {
		if got := jobs.StartupReason(tc.err); got != tc.want {
			t.Errorf("%s: StartupReason(%v) = %q, want %q", tc.name, tc.err, got, tc.want)
		}
	}

	for _, tc := range []struct {
		name  string
		err   error
		phase error
		text  string
	}{
		{"timeout_before_cleanup", errors.Join(proc.ErrCleanup, proc.ErrCleanupTimeout), proc.ErrCleanupTimeout, "cleanup_timeout"},
		{"drain_before_timeout", errors.Join(proc.ErrCleanupTimeout, proc.ErrDrain), proc.ErrDrain, "resource_drain_failed"},
		{"primary_before_cleanup", &proc.StartupError{Primary: context.Canceled, Cleanup: proc.ErrCleanupTimeout}, nil, "startup_canceled"},
	} {
		got, ok := jobs.KnownStartupReason(tc.err)
		if !ok || !errors.Is(got.LifecycleError, tc.phase) || got.Text != tc.text {
			t.Errorf("%s: diagnostic %+v, known=%t, want phase=%v text=%q", tc.name, got, ok, tc.phase, tc.text)
		}
	}
}

func TestRequiredCheckNormalizesTableAccessErrors(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	permErr := &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"target", postgres.ErrTarget},
		{"insufficient_privilege", permErr},
		{"missing_table", &pgconn.PgError{Code: pgerrcode.UndefinedTable}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			jobs.Register(r, "default", 1, noopWork[args]())
			r.Require(func(context.Context) error { return tc.err })
			err := jobs.Run(t.Context(), pool, r)
			if !errors.Is(err, jobs.ErrAccess) || jobs.StartupReason(err) != jobs.ErrAccess.Error() {
				t.Fatalf("Run = %v (reason=%q), want ErrAccess", err, jobs.StartupReason(err))
			}
			if got := jobs.StartupReason(tc.err); got != jobs.ErrAccess.Error() {
				t.Fatalf("StartupReason(%v) = %q, want %q", tc.err, got, jobs.ErrAccess.Error())
			}
		})
	}
	t.Run("canceled_during_required_check", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, noopWork[args]())
		r.Require(func(context.Context) error {
			cancel()
			return postgres.ErrTarget
		})
		err := jobs.Run(ctx, pool, r)
		if !errors.Is(err, context.Canceled) || errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("Run(canceled during check) = %v, want context.Canceled", err)
		}
	})
	t.Run("attempt_guard_redacts_pool_error_as_startup", func(t *testing.T) {
		r := jobs.NewRegistry()
		r.RequireAttemptGuard()
		jobs.Register(r, "default", 1, noopWork[args]())
		err := jobs.Run(t.Context(), pool, r)
		if !errors.Is(err, jobs.ErrStartup) || err.Error() != jobs.ErrStartup.Error() {
			t.Fatalf("Run(attempt guard on closed pool) = %v, want redacted ErrStartup", err)
		}
	})
}

func TestLockAttemptFailsClosedOnNilInputs(t *testing.T) {
	if err := jobs.LockAttempt(t.Context(), nil, &rivertype.JobRow{ID: 1}, rivertype.JobStateRunning); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("LockAttempt(nil tx) = %v, want ErrRegistry", err)
	}
	if err := jobs.LockAttempt(t.Context(), nil, nil, rivertype.JobStateRunning); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("LockAttempt(nil tx, nil job) = %v, want ErrRegistry", err)
	}
	var fakeTx pgx.Tx = noopTx{}
	if err := jobs.LockAttempt(t.Context(), fakeTx, nil, rivertype.JobStateRunning); !errors.Is(err, jobs.ErrAttempt) {
		t.Fatalf("LockAttempt(nil job) = %v, want ErrAttempt", err)
	}
	if err := jobs.LockAttempt(t.Context(), fakeTx, &rivertype.JobRow{ID: 1}, rivertype.JobStateRunning); !errors.Is(err, jobs.ErrAttempt) {
		t.Fatalf("LockAttempt(nil AttemptedAt) = %v, want ErrAttempt", err)
	}
}

type noopTx struct {
	pgx.Tx
}
