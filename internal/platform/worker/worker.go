package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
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
	ErrConfig       = configerr.New("worker")
	ErrStartup      = errors.New("worker_startup_failed")
	ErrDrainTimeout = errors.New("job_drain_timeout")
)

type Options struct {
	Owner          string
	ServiceName    string
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
	StartupTimeout time.Duration
	CheckAccess    func(context.Context, *pgxpool.Pool) error
}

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

func Run(ctx context.Context, opts Options, run func(context.Context, *pgxpool.Pool) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if run == nil {
		return configerr.ErrAssembly
	}

	runCtx := WithStartupBudget(ctx, opts.StartupTimeout)
	startup, cancelStartup := StartupContext(runCtx)
	defer cancelStartup()
	var telCfg telemetry.Config
	if opts.Telemetry != nil {
		telCfg = *opts.Telemetry
	}
	tel, err := telemetry.Start(startup, opts.ServiceName, telCfg)
	if err != nil {
		if ctxErr := runCtx.Err(); ctxErr != nil {
			return ctxErr
		}
		if errors.Is(err, telemetry.ErrConfig) {
			return fmt.Errorf("%w: %w", ErrConfig, err)
		}
		return err
	}
	var closePool func()
	var started bool
	defer func() { //nolint:contextcheck // detached telemetry flush during shutdown
		if errors.Is(err, ErrDrainTimeout) {
			return
		}
		if started {
			defer closePool()
		} else if closePool != nil {
			closePool()
		}
		_ = tel.Shutdown(telemetryShutdownTimeout)
	}()

	pool, err := postgres.NewWorkerPool(startup, opts.Owner, opts.Postgres)
	if err != nil {
		if errors.Is(err, postgres.ErrConfig) {
			return fmt.Errorf("%w: %w", ErrConfig, err)
		}
		return classifyStartupError(runCtx, startup, err)
	}
	var stopPoolMetrics func()
	closePool = func() {
		if stopPoolMetrics != nil {
			stopPoolMetrics()
		}
		closeCtx, done := context.WithTimeout(context.WithoutCancel(runCtx), poolCloseTimeout)
		defer done()
		_ = postgres.ClosePool(closeCtx, pool)
	}
	stopPoolMetrics = postgres.ObservePool(pool, "worker")

	if opts.CheckAccess != nil {
		if err := opts.CheckAccess(startup, pool); err != nil {
			return classifyStartupError(runCtx, startup, err)
		}
	}
	if err := startup.Err(); err != nil {
		return classifyStartupError(runCtx, startup, err)
	}
	cancelStartup()
	if err := runCtx.Err(); err != nil {
		return err
	}
	started = true
	service.LogRuntime(runCtx, "worker")
	return run(runCtx, pool)
}

func classifyStartupError(parent, startup context.Context, err error) error {
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}
	if startup.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ErrStartup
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
	var zero C
	file, err := service.ParseConfigFlag(serviceName, defaultFile, args)
	if err != nil {
		return zero, fmt.Errorf("%w: %w", ErrConfig, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	cfg, err := service.Load[C](file)
	if errors.Is(err, configerr.ErrInvalid) {
		return zero, fmt.Errorf("%w: %w", ErrConfig, err)
	}
	return cfg, err
}

func Main(exec func(ctx context.Context, args []string, stderr io.Writer) int) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	code := exec(ctx, args, os.Stderr)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func ReportFailure(stderr io.Writer, label string, err error, reason func(error) string) int {
	if err == nil {
		return 0
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	_, _ = fmt.Fprintln(stderr, label, "failed", reason(err))
	return 1
}
