package pgapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Role string

const (
	App     Role = "app"
	Webhook Role = "webhook"
	Reader  Role = "reader"
)

type Options struct {
	Owner          string
	ServiceName    string
	StartupTimeout time.Duration
	Role           Role
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
}

type BuildServer func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error)

type process struct {
	owner       string
	pool        *pgxpool.Pool
	tel         *telemetry.Handle
	stopMetrics func()
}

func Run(ctx context.Context, opts Options, build BuildServer) error {
	if build == nil {
		return configerr.ErrAssembly
	}
	return RunPrepared(ctx, opts, func(*proc.Scope) (BuildServer, error) { return build, nil })
}

func RunPrepared(ctx context.Context, opts Options, prepareBeforePool func(life *proc.Scope) (BuildServer, error)) error {
	if opts.Role == Reader {
		return ErrConfig.Field("Role", configerr.Unsupported)
	}
	return runPrepared(ctx, opts, prepareBeforePool)
}

func (opts Options) preparePool(ctx context.Context) (func() (*pgxpool.Pool, error), error) {
	switch opts.Role {
	case App:
		return postgres.PreparePool(ctx, opts.Owner, opts.Postgres)
	case Webhook:
		return postgres.PrepareWebhookPool(ctx, opts.Owner, opts.Postgres)
	case Reader:
		return postgres.PrepareReaderPool(ctx, opts.Owner, opts.Postgres)
	default:
		return nil, postgres.ErrConfig.Field("Role", configerr.Invalid)
	}
}

func runPrepared(ctx context.Context, opts Options, prepareBeforePool func(life *proc.Scope) (BuildServer, error)) error {
	if prepareBeforePool == nil || opts.StartupTimeout <= 0 {
		return configerr.ErrAssembly
	}
	p := process{owner: opts.Owner}
	app := httpassembly.Managed{
		StartupTimeout: opts.StartupTimeout,
		Stopping:       func() { fmt.Fprintln(os.Stderr, p.owner, "phase=stopping") },
		Cleanup:        p.cleanup,
	}
	err := app.Run(ctx, func(startup context.Context, life *proc.Scope) (*web.Server, error) {
		var cfg telemetry.Config
		if opts.Telemetry != nil {
			cfg = *opts.Telemetry
		}
		start, err := telemetry.Prepare(opts.ServiceName, cfg)
		if err != nil {
			return nil, err
		}
		open, err := opts.preparePool(startup)
		if err != nil {
			return nil, err
		}
		build, err := prepareBeforePool(life)
		if err != nil {
			return nil, err
		}
		if build == nil {
			return nil, configerr.ErrAssembly
		}
		p.pool, err = open()
		if err != nil {
			return nil, err
		}
		p.tel, err = start(startup)
		if err != nil {
			return nil, err
		}
		p.stopMetrics = postgres.ObservePool(p.pool, string(opts.Role))
		return build(startup, p.pool, life)
	})
	if err == nil {
		fmt.Fprintln(os.Stderr, p.owner, "phase=stopped")
	} else if errors.Is(err, web.ErrDrainTimeout) && p.pool != nil {
		fmt.Fprintf(os.Stderr, "%s phase=drain_timeout acquired=%d\n", p.owner, p.pool.Stat().AcquiredConns())
	}
	return err
}

func (p *process) cleanup(ctx context.Context, err error) error {
	if !proc.CanReleaseDependencies(err) {
		phase := "release_timeout"
		if errors.Is(err, proc.ErrDrain) {
			phase = "resource_drain_failed"
		}
		var acquired int32
		if p.pool != nil {
			acquired = p.pool.Stat().AcquiredConns()
		}
		fmt.Fprintf(os.Stderr, "%s phase=%s acquired=%d\n", p.owner, phase, acquired)
		return err
	}
	if p.pool == nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	if p.tel != nil {
		wait := time.Until(deadline) / 2
		if wait <= 0 {
			fmt.Fprintf(os.Stderr, "%s phase=telemetry_skipped cause=cleanup_timeout acquired=%d\n", p.owner, p.pool.Stat().AcquiredConns())
			return errors.Join(err, proc.ErrCleanupTimeout)
		}
		shutdownErr := p.tel.Shutdown(ctx, wait)
		p.stopMetrics()
		if shutdownErr != nil {
			fmt.Fprintln(os.Stderr, p.owner, "phase=telemetry_stopped outcome=failed")
		}
	}
	if time.Until(deadline) <= 0 || postgres.ClosePool(ctx, p.pool) != nil {
		fmt.Fprintf(os.Stderr, "%s phase=postgres_close_timeout acquired=%d\n", p.owner, p.pool.Stat().AcquiredConns())
		err = errors.Join(err, proc.ErrCleanupTimeout)
	}
	return err
}
