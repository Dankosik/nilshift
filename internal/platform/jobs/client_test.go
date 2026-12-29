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

func TestSharedPlanAndStopBudget(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	for _, tc := range []struct {
		name      string
		configure func(*jobs.Registry)
		want      string
	}{
		{"plan_before_worker", func(r *jobs.Registry) {
			jobs.DeclareKind[args](r, "work")
		}, ""},
		{"conflicting_stop", func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.SetStopBudget(time.Second, 3*time.Second)
		}, "stop_budget_conflict"},
		{"same_stop", func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.SetStopBudget(time.Second, 2*time.Second)
		}, ""},
		{"invalid_reserve", func(r *jobs.Registry) {
			r.RequireDrainReserve(-time.Second)
		}, "invalid_drain_reserve"},
		{"short_reserve_before_workers", func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.RequireDrainReserve(1500 * time.Millisecond)
			r.RequireDrainReserve(250 * time.Millisecond)
		}, "invalid_stop_budget"},
		{"short_reserve_after_workers", func(r *jobs.Registry) {
			r.RequireDrainReserve(250 * time.Millisecond)
			r.RequireDrainReserve(1500 * time.Millisecond)
			r.SetStopBudget(time.Second, 2*time.Second)
		}, "invalid_stop_budget"},
		{"shared_reserve", func(r *jobs.Registry) {
			r.RequireDrainReserve(time.Second)
			r.SetStopBudget(time.Second, 2*time.Second)
			r.RequireDrainReserve(time.Second)
		}, ""},
		{"queue_capacity", func(r *jobs.Registry) {
			jobs.Register(r, "work", 2, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		}, "queue_concurrency_conflict"},
		{"incomplete", func(r *jobs.Registry) {
			jobs.DeclareKind[otherArgs](r, "work")
		}, "missing_queue_handler"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			tc.configure(r)
			jobs.Register(r, "work", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
			err := jobs.Run(t.Context(), pool, r)
			if tc.want == "" {
				assertRegistryPassedToStartup(t, err)
			} else if !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid reason="+tc.want {
				t.Fatalf("unexpected startup result %v (%s)", err, jobs.StartupReason(err))
			}
		})
	}
}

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

func assertRegistryPassedToStartup(t *testing.T, err error) {
	t.Helper()
	if err == nil || errors.Is(err, jobs.ErrRegistry) || errors.Is(err, jobs.ErrUnknownKind) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		jobs.StartupReason(err) != "job_startup_failed" {
		t.Fatalf("Run got %v (reason=%q), want startup failure after registry validation", err, jobs.StartupReason(err))
	}
}

func TestWorkerRefusesEmptyRegistryAndEarlyStop(t *testing.T) {
	pool := postgrestest.ClosedPool(t)

	registry := jobs.NewRegistry()
	if err := jobs.Run(t.Context(), nil, registry); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("empty registry returned %v", err)
	}
	maintenance := jobs.NewRegistry()
	jobs.DeclareKind[args](maintenance, "default")
	if err := jobs.Run(t.Context(), nil, maintenance); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("registry without an executable queue returned %v", err)
	}
	jobs.Register(registry, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error {
		t.Error("work admitted during stop")
		return nil
	}))
	for _, tc := range []struct {
		name            string
		softStop, drain time.Duration
		valid           bool
	}{
		{"equal_budget", 3 * time.Second, 3 * time.Second, false},
		{"drain_less_than_soft_stop", 3 * time.Second, 2 * time.Second, false},
		{"negative_soft_stop", -time.Second, 2 * time.Second, false},
		{"zero_soft_stop_with_drain", 0, time.Second, false},
		{"soft_stop_with_zero_drain", time.Second, 0, false},
		{"custom_valid_budget", 100 * time.Millisecond, 300 * time.Millisecond, true},
		{"zero_resets_to_defaults", 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
			r.SetStopBudget(tc.softStop, tc.drain)
			err := jobs.Run(t.Context(), pool, r)
			if tc.valid {
				assertRegistryPassedToStartup(t, err)
				return
			}
			if !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("SetStopBudget(%v, %v) returned %v, want ErrRegistry", tc.softStop, tc.drain, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := jobs.Run(ctx, nil, registry); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled start returned %v", err)
	}
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	if err := jobs.Run(expired, nil, registry); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired start returned %v", err)
	}
}

func TestWorkerRejectsUnsupportedExtensionsAndNilWorkers(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	t.Run("job_args_with_hooks", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[argsWithHooks]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("JobArgsWithHooks returned %v, want ErrRegistry", err)
		}
	})
	t.Run("job_args_with_plugins", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[argsWithPlugins]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("JobArgsWithPlugins returned %v, want ErrRegistry", err)
		}
	})
	t.Run("maintenance_job_args_with_hooks", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.DeclareKind[argsWithHooks](r, "remote")
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("maintenance JobArgsWithHooks returned %v, want ErrRegistry", err)
		}
	})
	t.Run("untyped_nil_worker", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register[args](r, "default", 1, nil)
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("untyped nil worker returned %v, want ErrRegistry", err)
		}
	})
	t.Run("typed_nil_worker", func(t *testing.T) {
		r := jobs.NewRegistry()
		var w *nilReceiverWorker
		jobs.Register(r, "default", 1, w)
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("typed nil worker returned %v, want ErrRegistry", err)
		}
	})
}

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

func TestPeriodicRegistration(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*jobs.Registry)
		valid     bool
	}{
		{"consumer", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", time.Minute)
		}, true},
		{"other_leader", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[otherArgs](r, "remote", time.Minute)
			jobs.DeclareKind[otherArgs](r, "remote")
		}, true},
		{"invalid_inherited_options", func(r *jobs.Registry) {
			jobs.Periodic[invalidPeriodicArgs](r, time.Minute)
		}, false},
		{"invalid_max_attempts", func(r *jobs.Registry) {
			jobs.Periodic[invalidRetryArgs](r, time.Minute)
		}, false},
		{"invalid_remote_queue", func(r *jobs.Registry) {
			jobs.DeclareKind[otherArgs](r, "remote queue")
			jobs.RegisterPeriodic[otherArgs](r, "remote queue", time.Minute)
		}, false},
		{"duplicate_schedule", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", time.Minute)
			jobs.RegisterPeriodic[args](r, "work", time.Hour)
		}, false},
		{"unknown_kind", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[otherArgs](r, "work", time.Minute)
		}, false},
		{"invalid_interval", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "work", 0)
		}, false},
		{"wrong_queue", func(r *jobs.Registry) {
			jobs.RegisterPeriodic[args](r, "remote", time.Minute)
		}, false},
		{"stub_on_polled_queue", func(r *jobs.Registry) {
			jobs.DeclareKind[otherArgs](r, "work")
			jobs.RegisterPeriodic[otherArgs](r, "work", time.Minute)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r jobs.Registry
			jobs.Register(&r, "work", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
			tc.configure(&r)
			err := r.Validate()
			if tc.valid && err != nil || !tc.valid && !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("periodic registry valid=%t, got %v", tc.valid, err)
			}
		})
	}
}

func TestRegistryZeroValueValidationAndReuse(t *testing.T) {
	pool := postgrestest.ClosedPool(t)

	t.Run("zero_value_registry_reusable_across_runs", func(t *testing.T) {
		var r jobs.Registry
		jobs.Register(&r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		for range 2 {
			assertRegistryPassedToStartup(t, jobs.Run(t.Context(), pool, &r))
		}
	})

	t.Run("nil_registry_calls_are_safe", func(t *testing.T) {
		var r *jobs.Registry
		r.SetStopBudget(time.Second, 2*time.Second)
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.DeclareKind[args](r, "default")
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil registry Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("duplicate_kind_rejected", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("duplicate kind Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("duplicate_alias_across_kinds_rejected", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[argsWithAlias]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("duplicate alias across kinds Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("duplicate_alias_within_kind_rejected", func(t *testing.T) {
		r := jobs.NewRegistry()
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.DeclareKind[argsWithDupAlias](r, "remote")
		if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("duplicate alias within kind Run got %v, want ErrRegistry", err)
		}
	})

	t.Run("conflicting_queue_max_workers_rejected", func(t *testing.T) {
		matching := jobs.NewRegistry()
		jobs.Register(matching, "default", 2, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(matching, "default", 2, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		assertRegistryPassedToStartup(t, jobs.Run(t.Context(), pool, matching))

		conflicting := jobs.NewRegistry()
		jobs.Register(conflicting, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		jobs.Register(conflicting, "default", 2, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		if err := jobs.Run(t.Context(), pool, conflicting); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("conflicting queue maxWorkers Run got %v, want ErrRegistry", err)
		}
	})
}

func TestWorkerAccessNeedsPool(t *testing.T) {
	if err := jobs.CheckBaseWorkerAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("nil worker pool returned %v", err)
	}
}

func TestStartupReasonDistinguishesInterruptionsFromDependencyFailures(t *testing.T) {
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
		t.Run(tc.name, func(t *testing.T) {
			if got := jobs.StartupReason(tc.err); got != tc.want {
				t.Fatalf("StartupReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

func TestKnownStartupReasonSelectsPhaseFromPrimaryError(t *testing.T) {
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
		t.Run(tc.name, func(t *testing.T) {
			got, ok := jobs.KnownStartupReason(tc.err)
			if !ok || !errors.Is(got.LifecycleError, tc.phase) || got.Text != tc.text {
				t.Fatalf("diagnostic %+v, known=%t, want phase=%v text=%q", got, ok, tc.phase, tc.text)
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
		jobs.Register(r, "work", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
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

func TestRunWithPoolPassesBorrowedPoolAndCleansUpAssemblyFailure(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
	assemblyErr := errors.New("assembly stopped")
	closed := false
	err := (jobs.Runner{}).RunWithPool(t.Context(), pool, func(_ context.Context, borrowed *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		if borrowed != pool {
			t.Fatal("assembly got a different pool")
		}
		if err := life.OnClose(func(context.Context) error { closed = true; return nil }); err != nil {
			return nil, err
		}
		return nil, assemblyErr
	})
	if !errors.Is(err, assemblyErr) || !closed || postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("startup %v, released assembly resource=%t, expected caller pool to remain open", err, closed)
	}
}

type alternateArgs struct{}

func (alternateArgs) Kind() string { return "test_work_v1" }

func TestKnownKindsMatchQueueAndDecoderBeforeDatabaseAccess(t *testing.T) {
	for _, tc := range []struct {
		name     string
		complete func(*jobs.Registry)
		valid    bool
	}{
		{"leader", func(r *jobs.Registry) {
			jobs.DeclareKind[args](r, "work")
			jobs.DeclareKind[otherArgs](r, "remote")
			jobs.RegisterPeriodic[otherArgs](r, "remote", time.Minute)
		}, true},
		{"wrong_queue", func(r *jobs.Registry) { jobs.DeclareKind[args](r, "remote") }, false},
		{"invalid_remote_queue", func(r *jobs.Registry) { jobs.DeclareKind[otherArgs](r, "remote queue") }, false},
		{"wrong_decoder", func(r *jobs.Registry) { jobs.DeclareKind[alternateArgs](r, "work") }, false},
		{"alias_collision", func(r *jobs.Registry) { jobs.DeclareKind[argsWithAlias](r, "remote") }, false},
		{"missing_handler", func(r *jobs.Registry) { jobs.DeclareKind[otherArgs](r, "work") }, false},
		{"periodic_decoder", func(r *jobs.Registry) { jobs.RegisterPeriodic[alternateArgs](r, "work", time.Minute) }, false},
		{"periodic_queue", func(r *jobs.Registry) {
			jobs.DeclareKind[otherArgs](r, "remote")
			jobs.RegisterPeriodic[otherArgs](r, "different", time.Minute)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			jobs.Register(r, "work", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
			tc.complete(r)
			err := r.Validate()
			if tc.valid && err != nil || !tc.valid && !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("registry valid=%t, got %v", tc.valid, err)
			}
		})
	}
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

func TestRoutedRegistrationLocalWorkerAndValidateReuse(t *testing.T) {
	pool := new(pgxpool.Pool)
	apply := func(context.Context, pgx.Tx, routedArgs) error { return nil }
	confirm := func(context.Context, pgx.Tx, routedArgs) (bool, error) { return true, nil }

	for _, reserve := range []time.Duration{249 * time.Millisecond, 250 * time.Millisecond} {
		r := jobs.NewRegistry()
		r.SetStopBudget(time.Second, time.Second+reserve)
		jobs.RegisterLocal(r, pool, 1, apply, confirm)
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
	jobs.RegisterLocal(nilReg, pool, 1, apply, confirm)
	if err := nilReg.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil Validate = %v, want ErrRegistry", err)
	}

	r := jobs.NewRegistry()
	jobs.Periodic[routedArgs](r, time.Minute)
	jobs.Declare[remoteRoutedArgs](r)
	jobs.RegisterLocal(r, pool, 2, apply, confirm)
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
		{"nil_pool", func(r *jobs.Registry) { jobs.RegisterLocal(r, nil, 1, apply, confirm) }, "invalid_local_worker"},
		{"nil_apply", func(r *jobs.Registry) { jobs.RegisterLocal[routedArgs](r, pool, 1, nil, confirm) }, "invalid_local_worker"},
		{"nil_confirm", func(r *jobs.Registry) { jobs.RegisterLocal[routedArgs](r, pool, 1, apply, nil) }, "invalid_local_worker"},
		{"missing_routed_queue", func(r *jobs.Registry) {
			jobs.RegisterWorker(r, 1, river.WorkFunc(func(context.Context, *river.Job[unroutedArgs]) error { return nil }))
		}, "missing_queue"},
		{"first_error_preserved", func(r *jobs.Registry) {
			r.SetStopBudget(time.Second, 2*time.Second)
			r.SetStopBudget(time.Second, 3*time.Second)
			jobs.Register[args](r, "work", 1, nil)
		}, "stop_budget_conflict"},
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

func TestRequiredCheckNormalizesTableAccessErrors(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	permErr := &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"target", postgres.ErrTarget},
		{"insufficient_privilege", permErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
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
		jobs.Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[args]) error { return nil }))
		r.Require(func(context.Context) error {
			cancel()
			return postgres.ErrTarget
		})
		err := jobs.Run(ctx, pool, r)
		if !errors.Is(err, context.Canceled) || errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("Run(canceled during check) = %v, want context.Canceled", err)
		}
	})
}
