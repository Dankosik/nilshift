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

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

const (
	StartupTimeout           = 5 * time.Second
	poolCloseTimeout         = time.Second
	telemetryShutdownTimeout = 500 * time.Millisecond
)

var (
	ErrConfig         = configerr.New("worker")
	ErrStartup        = errors.New("worker_startup_failed")
	ErrStartupTimeout = fmt.Errorf("%w: startup_timeout", ErrStartup)
	ErrDrainTimeout   = errors.New("job_drain_timeout")
)

type Options struct {
	Owner          string
	ServiceName    string
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
	StartupTimeout time.Duration
	CheckAccess    func(context.Context, *pgxpool.Pool) error
}

type PrepareBeforePool func(context.Context, *proc.Scope) (Assemble, error)

type Assemble func(context.Context, *pgxpool.Pool, *proc.Scope) (Launch, error)

type Launch func(ctx context.Context, started func()) error

type startupDeadline struct{}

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

func StartupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Value(startupDeadline{}).(time.Time); ok {
		return context.WithDeadline(ctx, deadline)
	}
	return context.WithTimeout(ctx, StartupTimeout)
}

func Run(ctx context.Context, opts Options, run func(context.Context, *pgxpool.Pool) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if run == nil {
		return configerr.ErrAssembly
	}
	assemble := func(_ context.Context, pool *pgxpool.Pool, _ *proc.Scope) (Launch, error) {
		return func(ctx context.Context, started func()) error { started(); return run(ctx, pool) }, nil
	}
	return RunManaged(ctx, opts, func(context.Context, *proc.Scope) (Assemble, error) {
		return assemble, nil
	})
}

type process struct {
	pool        *pgxpool.Pool
	tel         *telemetry.Handle
	stopMetrics func()
}

func (p *process) open(ctx context.Context, opts Options) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var telCfg telemetry.Config
	if opts.Telemetry != nil {
		telCfg = *opts.Telemetry
	}
	var err error
	p.tel, err = telemetry.Start(ctx, opts.ServiceName, telCfg)
	if err != nil {
		if errors.Is(err, telemetry.ErrConfig) {
			return fmt.Errorf("%w: %w", ErrConfig, err)
		}
		return err
	}
	p.pool, err = postgres.NewWorkerPool(ctx, opts.Owner, opts.Postgres)
	if err != nil {
		if errors.Is(err, postgres.ErrConfig) {
			return fmt.Errorf("%w: %w", ErrConfig, err)
		}
		return err
	}
	p.stopMetrics = postgres.ObservePool(p.pool, "worker")
	if opts.CheckAccess != nil {
		if err := opts.CheckAccess(ctx, p.pool); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (p *process) cleanup(ctx context.Context, resources *proc.Resources) error {
	err := resources.Close(ctx)
	if !proc.CanReleaseDependencies(err) {
		return err
	}
	deadline, _ := ctx.Deadline()
	if budget := min(telemetryShutdownTimeout, time.Until(deadline)/2); budget > 0 && p.tel != nil {
		if shutdownErr := p.tel.Shutdown(ctx, budget); shutdownErr != nil {
			slog.WarnContext(ctx, "worker shutdown", "phase", "telemetry_stopped", "outcome", "failed")
		}
	}
	if p.stopMetrics != nil {
		p.stopMetrics()
	}
	if p.pool != nil && (ctx.Err() != nil || postgres.ClosePool(ctx, p.pool) != nil) {
		return errors.Join(err, proc.ErrCleanupTimeout)
	}
	return err
}

func (p *process) finish(ctx context.Context, resources *proc.Resources, starting bool, err error) error {
	resources.Stop()
	if errors.Is(err, ErrDrainTimeout) {
		p.reportTimeout(ctx, ErrDrainTimeout)
		return err
	}
	budget := poolCloseTimeout
	if p.tel != nil {
		budget += telemetryShutdownTimeout
	}
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer stop()
	closeErr := p.cleanup(cleanup, resources)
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
	var acquired int32
	if p.pool != nil {
		acquired = p.pool.Stat().AcquiredConns()
	}
	slog.ErrorContext(ctx, "worker shutdown", "reason", reason.Error(), "acquired", acquired)
}

func RunManaged(ctx context.Context, opts Options, prepare PrepareBeforePool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if prepare == nil || opts.StartupTimeout < 0 {
		return configerr.ErrAssembly
	}
	return runProcess(WithStartupBudget(ctx, opts.StartupTimeout), opts, nil, prepare)
}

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
	var p process
	var run Launch
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		assemble, err := prepare(startup, life)
		if err != nil {
			return err
		}
		if assemble == nil {
			return configerr.ErrAssembly
		}
		pool := borrowed
		if pool == nil {
			if err := p.open(startup, opts); err != nil {
				return err
			}
			pool = p.pool
		}
		run, err = assemble(startup, pool, life)
		if err == nil && run == nil {
			return configerr.ErrAssembly
		}
		return err
	})
	starting := true
	defer func() { err = p.finish(ctx, resources, starting, err) }()
	if err == nil {
		err = resources.CheckStartupAccess(startup)
	}
	if err == nil && borrowed == nil && opts.CheckAccess == nil {
		err = p.pool.Ping(startup)
		if err == nil {
			err = startup.Err()
		}
	}
	if err != nil {
		if borrowed != nil {
			return proc.CheckStartup(startup, err)
		}
		return classifyStartupError(ctx, startup, err)
	}
	stop := context.AfterFunc(ctx, resources.Stop)
	defer stop()
	err = run(ctx, func() {
		starting = false
		cancel()
		if borrowed == nil {
			service.LogRuntime(ctx, "worker")
		}
	})
	if starting {
		if borrowed == nil && ctx.Err() == nil && startup.Err() == context.DeadlineExceeded {
			return errors.Join(ErrStartupTimeout, err)
		}
		return proc.CheckStartup(startup, err)
	}
	return err
}

func classifyStartupError(parent, startup context.Context, err error) error {
	timedOut := startup.Err() == context.DeadlineExceeded
	if parent.Err() != nil {
		return proc.CheckStartup(parent, err)
	}
	if _, joined := errors.AsType[interface {
		error
		Unwrap() []error
	}](err); joined {
		if timedOut {
			return errors.Join(err, ErrStartupTimeout)
		}
		return err
	}
	if timedOut && errors.Is(err, context.DeadlineExceeded) {
		return ErrStartupTimeout
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ErrStartup
	}
	if timedOut {
		return errors.Join(err, ErrStartupTimeout)
	}
	return err
}

func ValidIdentity(owner, serviceName string) bool {
	return owner != "" && strings.TrimSpace(owner) == owner && telemetry.ValidServiceName(serviceName)
}

func CommandLabel(serviceName, fallback string) string {
	if !telemetry.ValidServiceName(serviceName) {
		return fallback
	}
	return strings.ReplaceAll(serviceName, "-", " ")
}

func LoadConfig[C any](ctx context.Context, serviceName, defaultFile string, args []string) (C, error) {
	cfg, err := service.LoadConfig[C](ctx, serviceName, defaultFile, args)
	return cfg, ConfigError(err)
}

func ConfigError(err error) error {
	if errors.Is(err, configerr.ErrInvalid) {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	return err
}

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
