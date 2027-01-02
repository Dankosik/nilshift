// Package worker provides lifecycle orchestration and readiness gating for
// PostgreSQL-backed background workers, enforcing startup budgets, synchronous
// startup confirmation, ordered cleanup, and dependency preservation on drain
// timeout.
package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/drain"
	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/telemetry"
)

const (
	// StartupTimeout is the default startup budget applied when no explicit
	// startup deadline is configured.
	StartupTimeout   = 5 * time.Second
	poolCloseTimeout = time.Second
)

var (
	// ErrConfig identifies invalid worker configuration.
	ErrConfig = configerr.New("worker")
	// ErrStartup identifies a worker startup failure before steady-state
	// execution began.
	ErrStartup = errors.New("worker_startup_failed")
	// ErrStartupTimeout indicates that startup exceeded its configured budget.
	ErrStartupTimeout = fmt.Errorf("%w: startup_timeout", ErrStartup)
	// ErrDrainTimeout indicates that active work did not finish within the
	// shutdown drain window; dependencies are left open rather than closed
	// under active work.
	ErrDrainTimeout = drain.Timeout("job_drain_timeout")
)

// Options configures a managed worker process opened by [Run] or [RunManaged].
type Options struct {
	Owner       string
	ServiceName string
	Postgres    postgres.Config
	Telemetry   *telemetry.Config
	// StartupTimeout overrides [StartupTimeout] when positive; negative values
	// fail assembly.
	StartupTimeout time.Duration
	// CheckAccess verifies required database privileges during startup. When
	// nil, managed startup falls back to pinging the worker pool.
	CheckAccess func(context.Context, *pgxpool.Pool) error
}

// PrepareBeforePool prepares resources on life before the PostgreSQL worker
// pool is opened and returns the [Assemble] stage.
type PrepareBeforePool func(context.Context, *proc.Scope) (Assemble, error)

// Assemble constructs a worker's [Launch] function using the opened or
// borrowed PostgreSQL pool and process resource scope.
type Assemble func(context.Context, *pgxpool.Pool, *proc.Scope) (Launch, error)

// Launch runs a worker after startup checks succeed. It must call started
// synchronously on its calling goroutine exactly once after finishing startup
// initialization and entering steady-state execution. Calling started cancels
// the startup context and transitions exit handling out of the startup phase.
// Calling started more than once joins [configerr.ErrAssembly]; returning nil
// without calling started fails with [configerr.ErrAssembly] (or
// [ErrStartupTimeout] if the managed startup budget expired).
type Launch func(ctx context.Context, started func()) error

type startupDeadlineKey struct{}

func startupDeadlineFrom(ctx context.Context) (time.Time, bool) {
	deadline, ok := ctx.Value(startupDeadlineKey{}).(time.Time)
	return deadline, ok
}

// WithStartupBudget records a startup deadline of timeout (defaulting to
// [StartupTimeout] when <= 0) on ctx, preserving any earlier startup deadline
// already present on ctx.
func WithStartupBudget(ctx context.Context, timeout time.Duration) context.Context {
	if timeout <= 0 {
		timeout = StartupTimeout
	}
	deadline := time.Now().Add(timeout)
	if original, ok := startupDeadlineFrom(ctx); ok && original.Before(deadline) {
		return ctx
	}
	return context.WithValue(ctx, startupDeadlineKey{}, deadline)
}

// StartupContext derives a startup context bounded by the deadline attached via
// [WithStartupBudget], or [StartupTimeout] if none is set.
func StartupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if deadline, ok := startupDeadlineFrom(ctx); ok {
		return context.WithDeadline(ctx, deadline)
	}
	return context.WithTimeout(ctx, StartupTimeout)
}

// Run runs a managed worker that immediately signals startup completion and
// invokes run with the opened worker PostgreSQL pool.
func Run(ctx context.Context, opts Options, run func(context.Context, *pgxpool.Pool) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if run == nil {
		return configerr.ErrAssembly
	}
	assemble := func(_ context.Context, pool *pgxpool.Pool, _ *proc.Scope) (Launch, error) {
		return func(ctx context.Context, started func()) error {
			started()
			return run(ctx, pool)
		}, nil
	}
	return RunManaged(ctx, opts, func(context.Context, *proc.Scope) (Assemble, error) {
		return assemble, nil
	})
}

// RunManaged runs a worker owning its telemetry and PostgreSQL worker pool.
// It runs prepare, opens dependencies, executes the returned [Assemble] and
// startup checks within the startup budget, invokes [Launch], and closes
// resources and the pool under a bounded cleanup context on exit. If shutdown
// fails with a non-releasable drain error (such as [ErrDrainTimeout]),
// dependencies are left open until process exit.
func RunManaged(ctx context.Context, opts Options, prepare PrepareBeforePool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if prepare == nil || opts.StartupTimeout < 0 {
		return configerr.ErrAssembly
	}
	return runProcess(WithStartupBudget(ctx, opts.StartupTimeout), opts, nil, prepare)
}

// RunWithPool runs a worker using a caller-owned PostgreSQL pool. Attached
// [*proc.Scope] resources and startup/drain lifecycles are managed like
// [RunManaged], but pool is never closed by RunWithPool.
func RunWithPool(ctx context.Context, pool *pgxpool.Pool, assemble Assemble) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil || assemble == nil {
		return configerr.ErrAssembly
	}
	if _, ok := startupDeadlineFrom(ctx); !ok {
		ctx = WithStartupBudget(ctx, StartupTimeout)
	}
	return runProcess(ctx, Options{}, pool, func(context.Context, *proc.Scope) (Assemble, error) {
		return assemble, nil
	})
}

func runProcess(ctx context.Context, opts Options, borrowed *pgxpool.Pool, prepare PrepareBeforePool) (err error) {
	startup, cancel := StartupContext(ctx)
	defer cancel()

	p := process{managed: borrowed == nil}
	resources, launch, err := p.assemble(startup, opts, borrowed, prepare)
	confirmations := 0
	defer func() { err = p.finish(ctx, resources, confirmations == 0, err) }()

	if err == nil {
		err = p.verifyStartup(startup, opts, resources)
	}
	if err != nil {
		return p.startupFailure(ctx, startup, err)
	}

	stop := context.AfterFunc(ctx, resources.Stop)
	defer stop()
	err = launch(ctx, func() {
		confirmations++
		if confirmations > 1 {
			return
		}
		cancel()
		if p.managed {
			service.LogRuntime(ctx, "worker")
		}
	})
	switch {
	case confirmations > 1:
		return errors.Join(err, configerr.ErrAssembly)
	case confirmations == 1:
		return err
	}
	if err = cmp.Or(err, startup.Err()); err == nil {
		return configerr.ErrAssembly
	}
	return p.startupFailure(ctx, startup, err)
}

type process struct {
	managed bool
	db      pgrun.Resources
}

func (p *process) assemble(startup context.Context, opts Options, borrowed *pgxpool.Pool, prepare PrepareBeforePool) (*proc.Resources, Launch, error) {
	var launch Launch
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		if err := startup.Err(); err != nil {
			return err
		}
		assemble, err := prepare(startup, life)
		if err != nil {
			return err
		}
		if assemble == nil {
			return configerr.ErrAssembly
		}
		pool := borrowed
		if p.managed {
			if err := p.open(startup, opts); err != nil {
				return err
			}
			pool = p.db.Pool
		}
		launch, err = assemble(startup, pool, life)
		if err == nil && launch == nil {
			return configerr.ErrAssembly
		}
		return err
	})
	return resources, launch, err
}

func (p *process) open(ctx context.Context, opts Options) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var telCfg telemetry.Config
	if opts.Telemetry != nil {
		telCfg = *opts.Telemetry
	}
	start, err := telemetry.Prepare(opts.ServiceName, telCfg)
	if err != nil {
		return ConfigError(err)
	}
	pool, err := postgres.NewWorkerPool(ctx, opts.Owner, opts.Postgres)
	if err != nil {
		return ConfigError(err)
	}
	if err := p.db.Start(ctx, pool, "worker", start); err != nil {
		return ConfigError(err)
	}
	if opts.CheckAccess != nil {
		if err := opts.CheckAccess(ctx, p.db.Pool); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (p *process) verifyStartup(startup context.Context, opts Options, resources *proc.Resources) error {
	if err := resources.CheckStartupAccess(startup); err != nil {
		return err
	}
	if p.managed && opts.CheckAccess == nil {
		if err := p.db.Pool.Ping(startup); err != nil {
			return err
		}
		return startup.Err()
	}
	return nil
}

func (p *process) startupFailure(parent, startup context.Context, err error) error {
	if p.managed {
		return classifyStartupError(parent, startup, err)
	}
	return proc.CheckStartup(startup, err)
}

func (p *process) finish(ctx context.Context, resources *proc.Resources, starting bool, err error) error {
	resources.Stop()
	if !proc.CanReleaseDependencies(err, ErrDrainTimeout) {
		p.reportTimeout(ctx, proc.ShutdownCause(err, ErrDrainTimeout))
		return err
	}
	budget := poolCloseTimeout + p.db.FlushReserve()
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer stop()
	result := p.db.Close(cleanup, resources.Close(cleanup))
	if result.TelemetryFailed {
		slog.WarnContext(cleanup, "worker shutdown", "phase", "telemetry_stopped", "outcome", "failed")
	}
	closeErr := result.Err
	if closeErr == nil {
		return err
	}
	switch {
	case errors.Is(closeErr, proc.ErrDrain):
		p.reportTimeout(ctx, proc.ErrDrain)
	case errors.Is(closeErr, proc.ErrCleanupTimeout):
		p.reportTimeout(ctx, proc.ErrCleanupTimeout)
	}
	if starting {
		return proc.StartupResult(err, closeErr)
	}
	return errors.Join(err, closeErr)
}

func (p *process) reportTimeout(ctx context.Context, reason error) {
	slog.ErrorContext(ctx, "worker shutdown", "reason", reason.Error(), "acquired", p.db.Acquired())
}

func classifyStartupError(parent, startup context.Context, err error) error {
	if parent.Err() != nil {
		return proc.CheckStartup(parent, err)
	}
	timedOut := startup.Err() == context.DeadlineExceeded
	if ctxerr.All(err, isContextError) {
		if timedOut {
			return ErrStartupTimeout
		}
		return ErrStartup
	}
	if timedOut {
		return errors.Join(err, ErrStartupTimeout)
	}
	return err
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
