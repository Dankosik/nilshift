package pgapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Role string

const (
	App    Role = "app"
	Reader Role = "reader"
)

type Options struct {
	Owner          string
	ServiceName    string
	StartupTimeout time.Duration
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
	Role           Role
	Prepare        func(*proc.Scope) error
}

type process struct {
	owner       string
	pool        *pgxpool.Pool
	tel         *telemetry.Handle
	stopMetrics func()
}

func Run(ctx context.Context, opts Options, mount func(context.Context, *pgxpool.Pool, *proc.Scope) (*web.Server, error)) error {
	if mount == nil || opts.StartupTimeout <= 0 {
		return configerr.ErrAssembly
	}
	startup, cancel := context.WithTimeout(ctx, opts.StartupTimeout)
	defer cancel()
	var cfg telemetry.Config
	if opts.Telemetry != nil {
		cfg = *opts.Telemetry
	}
	start, err := telemetry.Prepare(opts.ServiceName, cfg)
	if err != nil {
		return err
	}
	prepare := postgres.PreparePool
	switch opts.Role {
	case "":
		opts.Role = App
	case App:
	case Reader:
		prepare = postgres.PrepareReaderPool
	default:
		return postgres.ErrConfig.Field("Role", configerr.Invalid)
	}
	open, err := prepare(startup, opts.Owner, opts.Postgres)
	if err != nil {
		return err
	}
	p := process{owner: opts.Owner}
	var server *web.Server
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		if opts.Prepare != nil {
			if err := opts.Prepare(life); err != nil {
				return err
			}
		}
		var err error
		p.pool, err = open()
		if err != nil {
			return err
		}
		p.tel, err = start(startup)
		if err != nil {
			return err
		}
		p.stopMetrics = postgres.ObservePool(p.pool, string(opts.Role))
		server, err = mount(startup, p.pool, life)
		if err == nil && server == nil {
			return configerr.ErrAssembly
		}
		return err
	})
	if err == nil {
		err = resources.CheckAccess(startup)
	}
	if startup.Err() != nil {
		err = startup.Err()
	}
	cancel()
	var deadline time.Time
	if err == nil {
		server.Require(resources.CheckAccess)
		err = server.ServeManaged(ctx, func(end time.Time) {
			deadline = end
			resources.Stop()
			fmt.Fprintln(os.Stderr, p.owner, "phase=stopping")
		})
	}
	if errors.Is(err, web.ErrDrainTimeout) {
		fmt.Fprintf(os.Stderr, "%s phase=drain_timeout acquired=%d\n", p.owner, p.pool.Stat().AcquiredConns())
		return err
	}
	end := time.Now().Add(web.CleanupTimeout)
	if !deadline.IsZero() && deadline.Before(end) {
		end = deadline
	}
	clean, done := context.WithDeadline(context.WithoutCancel(ctx), end)
	defer done()
	cleanupErr := p.cleanup(clean, resources, err == nil)
	if cleanupErr != nil && err != nil && !errors.Is(err, web.ErrServe) {
		return &proc.StartupError{Primary: err, Cleanup: cleanupErr}
	}
	return errors.Join(err, cleanupErr)
}

func (p *process) cleanup(ctx context.Context, resources *proc.Resources, served bool) error {
	err := resources.Close(ctx)
	if errors.Is(err, proc.ErrDrain) || errors.Is(err, proc.ErrCleanupTimeout) {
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
	if served {
		fmt.Fprintf(os.Stderr, "%s phase=users_done acquired=%d\n", p.owner, p.pool.Stat().AcquiredConns())
	}
	if err == nil {
		fmt.Fprintln(os.Stderr, p.owner, "phase=resources_closed")
	} else {
		fmt.Fprintln(os.Stderr, p.owner, "phase=resources_closed outcome=failed")
	}
	deadline, _ := ctx.Deadline()
	if p.tel != nil {
		wait := min(web.CleanupTimeout, time.Until(deadline)) / 2
		if wait <= 0 {
			fmt.Fprintf(os.Stderr, "%s phase=telemetry_skipped cause=cleanup_timeout acquired=%d\n", p.owner, p.pool.Stat().AcquiredConns())
			return errors.Join(err, proc.ErrCleanupTimeout)
		}
		shutdownErr := p.tel.Shutdown(ctx, wait)
		p.stopMetrics()
		if shutdownErr != nil {
			fmt.Fprintln(os.Stderr, p.owner, "phase=telemetry_stopped outcome=failed")
		} else {
			fmt.Fprintln(os.Stderr, p.owner, "phase=telemetry_stopped")
		}
	}
	if time.Until(deadline) <= 0 || postgres.ClosePool(ctx, p.pool) != nil {
		fmt.Fprintf(os.Stderr, "%s phase=postgres_close_timeout acquired=%d\n", p.owner, p.pool.Stat().AcquiredConns())
		err = errors.Join(err, proc.ErrCleanupTimeout)
	} else {
		fmt.Fprintln(os.Stderr, p.owner, "phase=postgres_closed")
	}
	fmt.Fprintln(os.Stderr, p.owner, "phase=logger_closing")
	return err
}
