package jobs

import (
	"context"
	"errors"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func NoTelemetry[C any](*C) *telemetry.Config { return nil }

type Command[C any] struct {
	Owner      string
	ConfigFile string
	Postgres   func(*C) postgres.Config
	Telemetry  func(*C) *telemetry.Config
	Run        func(context.Context, *pgxpool.Pool, C) error
}

func Main(owner, configFile string, run func(context.Context, *pgxpool.Pool) error) {
	var runCfg func(context.Context, *pgxpool.Pool, Config) error
	if run != nil {
		runCfg = func(ctx context.Context, pool *pgxpool.Pool, _ Config) error { return run(ctx, pool) }
	}
	Command[Config]{
		Owner:      owner,
		ConfigFile: configFile,
		Postgres:   func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:  func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:        runCfg,
	}.Main()
}

func (c Command[C]) Main() {
	worker.Main(c.execute)
}

func (c Command[C]) execute(ctx context.Context, args []string, stderr io.Writer) int {
	return worker.ReportFailure(stderr, c.Owner+" jobs", c.serve(ctx, args), StartupReason)
}

func (c Command[C]) serve(ctx context.Context, args []string) error {
	if c.Postgres == nil || c.Telemetry == nil || c.Run == nil {
		return ErrRegistry
	}
	var cfg C
	if err := worker.LoadConfig(ctx, c.Owner+"-jobs", c.ConfigFile, args, &cfg); err != nil {
		if errors.Is(err, worker.ErrConfig) {
			return ErrConfig
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return worker.Run(ctx, worker.Options{
		Owner:       c.Owner,
		ServiceName: c.Owner + "-jobs",
		Postgres:    c.Postgres(&cfg),
		Telemetry:   c.Telemetry(&cfg),
	}, func(runCtx context.Context, pool *pgxpool.Pool) error {
		return c.Run(runCtx, pool, cfg)
	})
}
