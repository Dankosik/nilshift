package pgapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	service.Server `yaml:",inline"`
	TLS            web.TLS           `yaml:"TLS"`
	Postgres       postgres.Config   `yaml:"Postgres"`
	Telemetry      *telemetry.Config `yaml:"Telemetry"`
}

type LocalConfig struct {
	service.LocalConfig `yaml:",inline"`
	Postgres            postgres.Config   `yaml:"Postgres"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
}

func (c Config) base() Config { return c }

func (c LocalConfig) local() LocalConfig { return c }

func (c LocalConfig) Validate() error {
	if err := c.LocalConfig.Validate(); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

type LocalSettings interface {
	local() LocalConfig
}

type Profile struct {
	Owner          string
	ServiceName    string
	StartupTimeout time.Duration
	Role           Role
	ReaderView     string
	Writes         []postgres.WriteBudget
}

var ErrConfig = configerr.New("api")

func (p Profile) validate(timeoutMillis int64) error {
	switch {
	case p.Role == Reader && p.ReaderView == "":
		return ErrConfig.Field("ReaderView", configerr.Required)
	case p.Role != Reader && p.ReaderView != "":
		return ErrConfig.Field("ReaderView", configerr.Conflict)
	case p.Role == Reader && len(p.Writes) != 0:
		return ErrConfig.Field("Writes", configerr.Conflict)
	}
	return ValidateWrites(timeoutMillis, p.Writes)
}

func ValidateWrites(timeoutMillis int64, writes []postgres.WriteBudget) error {
	for _, w := range writes {
		err := w.ValidateTimeout(timeoutMillis)
		if err == nil {
			continue
		}
		if errors.Is(err, budget.ErrTimeoutConflict) {
			return ErrConfig.Field("TimeoutMillis", configerr.Conflict)
		}
		return errors.Join(ErrConfig, err)
	}
	return nil
}

func (p Profile) checks(pool *pgxpool.Pool, product postgres.Checks) postgres.Checks {
	if p.Role != Reader {
		return product
	}
	return postgres.Checks{
		Schema: product.Schema,
		Access: func(ctx context.Context) error {
			if err := postgres.CheckReaderAccess(ctx, pool, p.ReaderView); err != nil || product.Access == nil {
				return err
			}
			return product.Access(ctx)
		},
	}
}

type Mount[C any] func(*http.ServeMux, *pgxpool.Pool, C, *proc.Scope) (postgres.Checks, error)

type BuildAPI func(mux *http.ServeMux, pool *pgxpool.Pool) (postgres.Checks, error)

type Prepare[C any] func(config C, life *proc.Scope) (BuildAPI, error)

func (mount Mount[C]) prepare() Prepare[C] {
	if mount == nil {
		return nil
	}
	return func(c C, life *proc.Scope) (BuildAPI, error) {
		return func(mux *http.ServeMux, pool *pgxpool.Pool) (postgres.Checks, error) {
			return mount(mux, pool, c, life)
		}, nil
	}
}

func MainPublicHTTPS[C interface{ base() Config }](profile Profile, mount Mount[C]) {
	MainPublicHTTPSPrepared(profile, mount.prepare())
}

func MainPublicHTTPSPrepared[C interface{ base() Config }](profile Profile, prepareBeforePool Prepare[C]) {
	Command(profile.Owner, func(ctx context.Context, c C) error {
		cfg := c.base()
		tls, err := httpassembly.PrepareHTTPS(cfg.Server, cfg.TLS)
		if err != nil {
			return err
		}
		return serve(ctx, profile, cfg, c, prepareBeforePool, tls)
	})
}

func MainLocal[C LocalSettings](profile Profile, file string, mount Mount[C]) {
	command(profile.Owner, file, func(ctx context.Context, c C) error {
		return local(ctx, profile, c, mount)
	})
}

func RunLocal[C LocalSettings](ctx context.Context, profile Profile, c C, mount Mount[C]) error {
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return local(ctx, profile, c, mount)
}

func local[C LocalSettings](ctx context.Context, profile Profile, c C, mount Mount[C]) error {
	cfg := c.local()
	if err := cfg.Validate(); err != nil {
		return err
	}
	base := Config{
		Server:    web.LocalServer(cfg.LocalConfig),
		Postgres:  cfg.Postgres,
		Telemetry: cfg.Telemetry,
	}
	return serve(ctx, profile, base, c, mount.prepare(), nil)
}

func serve[C any](ctx context.Context, p Profile, cfg Config, c C, prepare Prepare[C], tls web.Option) error {
	if prepare == nil {
		return configerr.ErrAssembly
	}
	if err := p.validate(cfg.TimeoutMillis); err != nil {
		return err
	}
	opts := Options{
		Owner:          p.Owner,
		ServiceName:    p.ServiceName,
		StartupTimeout: p.StartupTimeout,
		Role:           p.Role,
		Postgres:       cfg.Postgres,
		Telemetry:      cfg.Telemetry,
	}
	return runPrepared(ctx, opts, func(life *proc.Scope) (BuildServer, error) {
		build, err := prepare(c, life)
		if err != nil {
			return nil, err
		}
		if build == nil {
			return nil, configerr.ErrAssembly
		}
		return func(startup context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*web.Server, error) {
			mux := http.NewServeMux()
			product, err := build(mux, pool)
			if err != nil {
				return nil, err
			}
			checks := p.checks(pool, product)
			if err := checks.Startup(startup); err != nil {
				return nil, err
			}
			return web.New(cfg.Server, mux, tls, web.WithReady(checks.Ready))
		}, nil
	})
}
