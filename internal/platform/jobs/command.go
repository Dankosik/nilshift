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

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func NoTelemetry[C any](*C) *telemetry.Config { return nil }

type Command[C any] struct {
	Owner              string
	ConfigFile         string
	Postgres           func(*C) postgres.Config
	Telemetry          func(*C) *telemetry.Config
	StartupTimeout     time.Duration
	Prepare            func(context.Context, C, *proc.Scope) (Assemble, error)
	CheckAccess        func(context.Context, *pgxpool.Pool) error
	BeforeIntake       worker.BeforeIntake
	RunWithDiagnostics func(context.Context, C, func(context.Context, worker.BeforeIntake) error) error
	Assemble           func(context.Context, *pgxpool.Pool, C, *proc.Scope) (*Registry, error)
}

func (c Command[C]) Main() {
	service.Main(c.execute)
}

func (c Command[C]) execute(ctx context.Context, args []string, stderr io.Writer) int {
	err := c.serve(ctx, args)
	return worker.ReportFailure(stderr, c.Owner+" jobs", err, StartupReason)
}

func (c Command[C]) serviceName() string {
	return c.Owner + "-jobs"
}

func (c Command[C]) serve(ctx context.Context, args []string) error {
	if c.Postgres == nil || c.Telemetry == nil || (c.Prepare == nil) == (c.Assemble == nil) || !worker.ValidIdentity(c.Owner, c.serviceName()) {
		return ErrRegistry
	}
	ctx = worker.WithStartupBudget(ctx, c.StartupTimeout)
	startup, cancel := worker.StartupContext(ctx)
	defer cancel()
	cfg, err := worker.LoadConfig[C](startup, c.serviceName(), c.ConfigFile, args)
	if err != nil {
		return err
	}
	if err := startup.Err(); err != nil {
		return err
	}
	cancel()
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
	opts := worker.Options{
		Owner:          c.Owner,
		ServiceName:    c.serviceName(),
		Postgres:       c.Postgres(&cfg),
		Telemetry:      c.Telemetry(&cfg),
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
