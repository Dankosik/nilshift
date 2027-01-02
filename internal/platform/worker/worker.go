// Package worker provides lifecycle orchestration and readiness gating for
// PostgreSQL-backed background workers, enforcing startup budgets, synchronous
// startup confirmation, ordered cleanup, and dependency preservation on drain
// timeout.
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/drain"
	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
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

type startupDeadline struct{}

// WithStartupBudget records a startup deadline of timeout (defaulting to
// [StartupTimeout] when <= 0) on ctx, preserving any earlier startup deadline
// already present on ctx.
func WithStartupBudget(ctx context.Context, timeout time.Duration) context.Context {
	if timeout <= 0 {
		timeout = StartupTimeout
	}
	deadline := time.Now().Add(timeout)
	if original, ok := ctx.Value(startupDeadline{}).(time.Time); ok && original.Before(deadline) {
		return ctx
	}
	return context.WithValue(ctx, startupDeadline{}, deadline)
}

// StartupContext derives a startup context bounded by the deadline attached via
// [WithStartupBudget], or [StartupTimeout] if none is set.
func StartupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Value(startupDeadline{}).(time.Time); ok {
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

type process struct{ db pgrun.Resources }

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
	if errors.Is(closeErr, proc.ErrDrain) {
		p.reportTimeout(ctx, proc.ErrDrain)
	} else if errors.Is(closeErr, proc.ErrCleanupTimeout) {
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
	if ctx.Value(startupDeadline{}) == nil {
		ctx = WithStartupBudget(ctx, StartupTimeout)
	}
	return runProcess(ctx, Options{}, pool, func(context.Context, *proc.Scope) (Assemble, error) {
		return assemble, nil
	})
}

func runProcess(ctx context.Context, opts Options, borrowed *pgxpool.Pool, prepare PrepareBeforePool) (err error) {
	startup, cancel := StartupContext(ctx)
	defer cancel()
	managed := borrowed == nil
	var p process
	var run Launch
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
		if managed {
			if err := p.open(startup, opts); err != nil {
				return err
			}
			pool = p.db.Pool
		}
		run, err = assemble(startup, pool, life)
		if err == nil && run == nil {
			return configerr.ErrAssembly
		}
		return err
	})
	confirmations := 0
	defer func() { err = p.finish(ctx, resources, confirmations == 0, err) }()
	if err == nil {
		err = resources.CheckStartupAccess(startup)
	}
	if err == nil && managed && opts.CheckAccess == nil {
		err = p.db.Pool.Ping(startup)
		if err == nil {
			err = startup.Err()
		}
	}
	if err != nil {
		if managed {
			return classifyStartupError(ctx, startup, err)
		}
		return proc.CheckStartup(startup, err)
	}

	stop := context.AfterFunc(ctx, resources.Stop)
	defer stop()
	err = run(ctx, func() {
		confirmations++
		if confirmations > 1 {
			return
		}
		cancel()
		if managed {
			service.LogRuntime(ctx, "worker")
		}
	})
	if confirmations > 1 {
		return errors.Join(err, configerr.ErrAssembly)
	}
	if confirmations == 1 {
		return err
	}
	if managed && ctx.Err() == nil && startup.Err() == context.DeadlineExceeded {
		return errors.Join(ErrStartupTimeout, err)
	}
	if cause := proc.CheckStartup(startup, err); cause != nil {
		return cause
	}
	return configerr.ErrAssembly
}

func classifyStartupError(parent, startup context.Context, err error) error {
	if parent.Err() != nil {
		return proc.CheckStartup(parent, err)
	}
	timedOut := startup.Err() == context.DeadlineExceeded
	_, joined := errors.AsType[interface {
		error
		Unwrap() []error
	}](err)
	if !joined {
		if timedOut && errors.Is(err, context.DeadlineExceeded) {
			return ErrStartupTimeout
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return ErrStartup
		}
	}
	if timedOut {
		return errors.Join(err, ErrStartupTimeout)
	}
	return err
}

// ValidIdentity reports whether owner is non-empty without leading or trailing
// whitespace and serviceName satisfies [telemetry.ValidServiceName].
func ValidIdentity(owner, serviceName string) bool {
	return owner != "" && strings.TrimSpace(owner) == owner && telemetry.ValidServiceName(serviceName)
}

// CommandLabel formats serviceName with hyphens replaced by spaces for error
// messages, returning fallback if serviceName is not a valid service name.
func CommandLabel(serviceName, fallback string) string {
	if !telemetry.ValidServiceName(serviceName) {
		return fallback
	}
	return strings.ReplaceAll(serviceName, "-", " ")
}

// LoadConfig loads strict YAML configuration via [service.LoadConfig] and
// wraps validation errors with [ErrConfig].
func LoadConfig[C any](ctx context.Context, defaultFile string, args []string) (C, error) {
	cfg, err := service.LoadConfig[C](ctx, defaultFile, args)
	return cfg, ConfigError(err)
}

// ConfigError wraps errors matching [configerr.ErrInvalid] with [ErrConfig]
// and returns other errors unchanged.
func ConfigError(err error) error {
	if errors.Is(err, configerr.ErrInvalid) {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	return err
}

// ReportFailure writes a single-line failure diagnostic to stderr (defaulting
// to [os.Stderr]) using reason, distinguishing [*proc.StartupError] cleanup
// failures, and returns exit code 0 when err is nil or 1 otherwise.
func ReportFailure(stderr io.Writer, label string, err error, reason func(error) string) int {
	if err == nil {
		return 0
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		_, _ = fmt.Fprintf(stderr, "%s failed %s cleanup=%s\n", label, reason(failure.Primary), reason(failure.Cleanup))
	} else {
		_, _ = fmt.Fprintln(stderr, label, "failed", reason(err))
	}
	return 1
}
