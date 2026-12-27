package pgapi

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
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
}

type Mount[C any] func(context.Context, *http.ServeMux, *pgxpool.Pool, C, *proc.Scope) (checkAccess func(context.Context) error, err error)

func MainHTTPS[C interface {
	base() Config
	Validate() error
}](profile Profile, mount Mount[C]) {
	Command(profile.Owner, func(ctx context.Context, c C) error {
		cfg := c.base()
		if err := web.ValidateHTTPS(cfg.Server); err != nil {
			return err
		}
		option, err := web.PrepareTLS(cfg.TLS)
		if err != nil {
			return err
		}
		return serve(ctx, profile, cfg, c, mount, option)
	})
}

func MainLocal[C LocalSettings](profile Profile, mount Mount[C]) {
	Command(profile.Owner, func(ctx context.Context, c C) error {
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
	if err := cfg.LocalConfig.Validate(); err != nil {
		return err
	}
	return serve(ctx, profile, Config{Server: web.LocalServer(cfg.LocalConfig), Postgres: cfg.Postgres, Telemetry: cfg.Telemetry}, c, mount)
}

func serve[C any](ctx context.Context, p Profile, cfg Config, c C, mount Mount[C], options ...web.Option) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	opts := Options{Profile: p, Postgres: cfg.Postgres, Telemetry: cfg.Telemetry}
	return Run(ctx, opts, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
		mux := http.NewServeMux()
		check, err := mount(startup, mux, pool, c, life)
		if err != nil {
			return nil, err
		}
		if err := life.Require(check); err != nil {
			return nil, err
		}
		return web.New(cfg.Server, mux, options...)
	})
}
