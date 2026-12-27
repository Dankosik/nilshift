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
	cfg, err := worker.LoadConfig[C](ctx, c.Owner+"-jobs", c.ConfigFile, args)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return RunManaged(ctx, worker.Options{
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
	if assemble == nil {
		return ErrRegistry
	}
	return worker.RunManaged(ctx, opts, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (func(context.Context) error, error) {
		r, err := assemble(startup, pool, life)
		if err != nil {
			return nil, err
		}
		return prepare(startup, pool, r)
	})
}

func RunWithPool(ctx context.Context, pool *pgxpool.Pool, assemble func(context.Context, *proc.Scope) (*Registry, error)) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil || assemble == nil {
		return ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, worker.StartupTimeout)
	defer cancel()
	var run func(context.Context) error
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		r, err := assemble(startup, life)
		if err != nil {
			return err
		}
		run, err = prepare(startup, pool, r)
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
	return run(ctx)
}
