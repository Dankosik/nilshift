package pgapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/internal/pgrun"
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

type process struct {
	opts              Options
	prepareBeforePool func(*proc.Scope) (BuildServer, error)

	db pgrun.Resources
}

func runPrepared(ctx context.Context, opts Options, prepareBeforePool func(*proc.Scope) (BuildServer, error)) error {
	if prepareBeforePool == nil || opts.StartupTimeout <= 0 {
		return configerr.ErrAssembly
	}
	p := process{opts: opts, prepareBeforePool: prepareBeforePool}
	app := httpassembly.Managed{
		StartupTimeout: opts.StartupTimeout,
		Stopping:       func() { fmt.Fprintln(os.Stderr, opts.Owner, "phase=stopping") },
		Cleanup:        p.cleanup,
	}
	err := app.Run(ctx, p.assemble)
	if err == nil {
		fmt.Fprintln(os.Stderr, opts.Owner, "phase=stopped")
	} else if errors.Is(err, web.ErrDrainTimeout) && p.db.Pool != nil {
		p.reportPool("drain_timeout")
	}
	return err
}

func (p *process) assemble(startup context.Context, life *proc.Scope) (*web.Server, error) {
	var cfg telemetry.Config
	if p.opts.Telemetry != nil {
		cfg = *p.opts.Telemetry
	}
	startTelemetry, err := telemetry.Prepare(p.opts.ServiceName, cfg)
	if err != nil {
		return nil, err
	}
	openPool, err := p.opts.preparePool(startup)
	if err != nil {
		return nil, err
	}
	build, err := p.prepareBeforePool(life)
	if err != nil {
		return nil, err
	}
	if build == nil {
		return nil, configerr.ErrAssembly
	}

	pool, err := openPool()
	if err != nil {
		return nil, err
	}
	if err := p.db.Start(startup, pool, string(p.opts.Role), startTelemetry); err != nil {
		return nil, err
	}
	return build(startup, p.db.Pool, life)
}

func (p *process) cleanup(ctx context.Context, release error) error {
	result := p.db.Close(ctx, release)
	if result.TelemetryFailed {
		fmt.Fprintln(os.Stderr, p.opts.Owner, "phase=telemetry_stopped outcome=failed")
	}
	if result.Phase == "telemetry_skipped" {
		fmt.Fprintf(os.Stderr, "%s phase=telemetry_skipped cause=cleanup_timeout acquired=%d\n", p.opts.Owner, p.db.Acquired())
	} else if result.Phase != "" {
		p.reportPool(result.Phase)
	}
	return result.Err
}

func (p *process) reportPool(phase string) {
	fmt.Fprintf(os.Stderr, "%s phase=%s acquired=%d\n", p.opts.Owner, phase, p.db.Acquired())
}
