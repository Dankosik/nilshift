package jobs

import (
	"context"
	"io"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

// Config is the base strict YAML configuration for a managed River worker
// executable.
type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

// JobConfig implements [Settings] by returning c.
func (c Config) JobConfig() Config { return c }

// Settings is implemented by worker configuration structs that embed or supply
// base River worker [Config].
type Settings interface {
	JobConfig() Config
}

// Command configures a managed River worker CLI executable. Exactly one of
// Prepare or Assemble must be set, and BeforeIntake cannot be combined with
// RunWithDiagnostics.
type Command[C Settings] struct {
	Owner string
	// ServiceName defaults to "<Owner>-jobs" when empty.
	ServiceName string
	ConfigFile  string
	// FailureReason formats startup and shutdown errors; defaults to
	// [StartupReason].
	FailureReason  func(error) string
	StartupTimeout time.Duration
	// Prepare runs before the worker pool opens and returns the [Assemble] step.
	// Mutually exclusive with Assemble.
	Prepare     func(context.Context, C, *proc.Scope) (Assemble, error)
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// BeforeIntake runs immediately before River intake starts. Mutually
	// exclusive with RunWithDiagnostics.
	BeforeIntake worker.BeforeIntake
	// RunWithDiagnostics wraps execution with a diagnostics provider (such as
	// workerhttp.Local) that supplies [worker.BeforeIntake].
	RunWithDiagnostics func(context.Context, C, func(context.Context, worker.BeforeIntake) error) error
	// Assemble builds the [Registry] using the opened worker pool. Mutually
	// exclusive with Prepare.
	Assemble func(context.Context, *pgxpool.Pool, C, *proc.Scope) (*Registry, error)
}

func (c Command[C]) valid() bool {
	return (c.Prepare == nil) != (c.Assemble == nil) && worker.ValidIdentity(c.Owner, c.serviceName())
}

// Main loads strict YAML configuration and runs the worker through
// [service.Main], printing redacted startup diagnostics on failure.
func (c Command[C]) Main() {
	service.Main(c.execute)
}

func (c Command[C]) execute(ctx context.Context, args []string, stderr io.Writer) int {
	err := c.serve(ctx, args)
	reason := c.FailureReason
	if reason == nil {
		reason = StartupReason
	}
	return worker.ReportFailure(stderr, worker.CommandLabel(c.ServiceName, c.Owner+" jobs"), err, reason)
}

func (c Command[C]) serviceName() string {
	if c.ServiceName != "" {
		return c.ServiceName
	}
	return c.Owner + "-jobs"
}

func (c Command[C]) serve(ctx context.Context, args []string) error {
	if !c.valid() {
		return ErrRegistry
	}
	ctx = worker.WithStartupBudget(ctx, c.StartupTimeout)
	startup, cancel := worker.StartupContext(ctx)
	defer cancel()
	cfg, err := worker.LoadConfig[C](startup, c.ConfigFile, args)
	if err != nil {
		return err
	}
	if err := startup.Err(); err != nil {
		return err
	}
	cancel()
	return c.runValidated(ctx, cfg)
}

// Run validates cfg and runs the managed River worker until ctx is canceled.
func (c Command[C]) Run(ctx context.Context, cfg C) error {
	if !c.valid() {
		return ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx = worker.WithStartupBudget(ctx, c.StartupTimeout)
	if err := service.ValidateConfig(&cfg); err != nil {
		return worker.ConfigError(err)
	}
	return c.runValidated(ctx, cfg)
}

func (c Command[C]) runValidated(ctx context.Context, cfg C) error {
	if c.RunWithDiagnostics != nil {
		if c.BeforeIntake != nil {
			return ErrRegistry
		}
		return c.RunWithDiagnostics(ctx, cfg, func(life context.Context, bind worker.BeforeIntake) error {
			return c.run(life, cfg, bind)
		})
	}
	return c.run(ctx, cfg, c.BeforeIntake)
}

func (c Command[C]) run(ctx context.Context, cfg C, before worker.BeforeIntake) error {
	base := cfg.JobConfig()
	opts := worker.Options{
		Owner:          c.Owner,
		ServiceName:    c.serviceName(),
		Postgres:       base.Postgres,
		Telemetry:      base.Telemetry,
		StartupTimeout: c.StartupTimeout,
		CheckAccess:    c.CheckAccess,
	}
	runner := Runner{BeforeIntake: before}
	if c.Prepare != nil {
		return runner.runManaged(ctx, opts, func(startup context.Context, life *proc.Scope) (Assemble, error) {
			return c.Prepare(startup, cfg, life)
		})
	}
	return runner.RunManaged(ctx, opts, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*Registry, error) {
		return c.Assemble(startup, pool, cfg, life)
	})
}
