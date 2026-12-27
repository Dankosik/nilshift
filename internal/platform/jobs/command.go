package jobs

import (
	"cmp"
	"context"
	"errors"
	"io"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func NoTelemetry[C any](*C) *telemetry.Config { return nil }

type Command[C any] struct {
	Owner          string
	ConfigFile     string
	Postgres       func(*C) postgres.Config
	Telemetry      func(*C) *telemetry.Config
	StartupTimeout time.Duration
	Prepare        func(context.Context, *C, *proc.Scope) error
	CheckAccess    func(context.Context, *pgxpool.Pool) error
	BeforeIntake   worker.BeforeIntake
	Diagnostics    func(context.Context, C, func(context.Context, worker.BeforeIntake) error) error
	Assemble       func(context.Context, *pgxpool.Pool, C, *proc.Scope) (*Registry, error)
}

func (c Command[C]) Main() {
	worker.Main(c.execute)
}

func (c Command[C]) execute(ctx context.Context, args []string, stderr io.Writer) int {
	err := c.serve(ctx, args)
	return worker.ReportFailure(stderr, c.Owner+" jobs", err, StartupReason)
}

func (c Command[C]) serve(ctx context.Context, args []string) error {
	if c.Postgres == nil || c.Telemetry == nil || c.Assemble == nil || !worker.ValidIdentity(c.Owner, c.Owner+"-jobs") {
		return ErrRegistry
	}
	ctx = worker.WithStartupBudget(ctx, c.StartupTimeout)
	startup, cancel := worker.StartupContext(ctx)
	defer cancel()
	cfg, err := worker.LoadConfig[C](startup, c.Owner+"-jobs", c.ConfigFile, args)
	if err != nil {
		return err
	}
	if err := startup.Err(); err != nil {
		return err
	}
	cancel()
	if c.Diagnostics != nil {
		if c.BeforeIntake != nil {
			return ErrRegistry
		}
		return c.Diagnostics(ctx, cfg, func(life context.Context, bind worker.BeforeIntake) error {
			return c.run(life, cfg, bind)
		})
	}
	return c.run(ctx, cfg, c.BeforeIntake)
}

func (c Command[C]) run(ctx context.Context, cfg C, before worker.BeforeIntake) error {
	return (Runner{BeforeIntake: before}).RunManaged(ctx, worker.Options{
		Owner:          c.Owner,
		ServiceName:    c.Owner + "-jobs",
		Postgres:       c.Postgres(&cfg),
		Telemetry:      c.Telemetry(&cfg),
		StartupTimeout: c.StartupTimeout,
		CheckAccess:    c.CheckAccess,
		Prepare: func(startup context.Context, life *proc.Scope) error {
			if c.Prepare == nil {
				return nil
			}
			return c.Prepare(startup, &cfg, life)
		},
	}, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*Registry, error) {
		return c.Assemble(startup, pool, cfg, life)
	})
}

func RunManaged(ctx context.Context, opts worker.Options, assemble func(context.Context, *pgxpool.Pool, *proc.Scope) (*Registry, error)) error {
	return (Runner{}).RunManaged(ctx, opts, assemble)
}

func (runner Runner) RunManaged(ctx context.Context, opts worker.Options, assemble func(context.Context, *pgxpool.Pool, *proc.Scope) (*Registry, error)) error {
	if assemble == nil {
		return ErrRegistry
	}
	return worker.RunManaged(ctx, opts, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (worker.Launch, error) {
		r, err := assemble(startup, pool, life)
		if err != nil {
			return nil, err
		}
		return runner.managed(life, pool, opts.CheckAccess).prepare(startup, pool, r)
	})
}

func (runner Runner) managed(life *proc.Scope, pool *pgxpool.Pool, check func(context.Context, *pgxpool.Pool) error) Runner {
	ready := runner.Ready
	runner.Ready = func(ctx context.Context) bool {
		return (check == nil || check(ctx, pool) == nil) && life.CheckAccess(ctx) == nil && (ready == nil || ready(ctx))
	}
	return runner
}

func RunWithPool(ctx context.Context, pool *pgxpool.Pool, assemble func(context.Context, *proc.Scope) (*Registry, error)) error {
	return (Runner{}).RunWithPool(ctx, pool, assemble)
}

func (runner Runner) RunWithPool(ctx context.Context, pool *pgxpool.Pool, assemble func(context.Context, *proc.Scope) (*Registry, error)) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil || assemble == nil {
		return ErrRegistry
	}
	startup, cancel := worker.StartupContext(ctx)
	defer cancel()
	var run worker.Launch
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		r, err := assemble(startup, life)
		if err != nil {
			return err
		}
		run, err = runner.managed(life, pool, nil).prepare(startup, pool, r)
		return err
	})
	defer func() {
		resources.Stop()
		if errors.Is(err, ErrDrainTimeout) {
			return
		}
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		if closeErr := resources.Close(cleanup); closeErr != nil {
			if err != nil {
				err = &proc.StartupError{Primary: err, Cleanup: closeErr}
			} else {
				err = closeErr
			}
		}
	}()
	if err != nil {
		return cmp.Or(startup.Err(), err)
	}
	if err := resources.CheckAccess(startup); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, resources.Stop)
	defer stop()
	return run(ctx, cancel)
}
