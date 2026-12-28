package pgapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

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

type Checks struct {
	Schema func(context.Context) error
	Access func(context.Context) error
}

func (c Checks) Startup(ctx context.Context) error {
	if c.Schema == nil || c.Access == nil {
		return configerr.ErrAssembly
	}
	if err := c.Schema(ctx); err != nil {
		return err
	}
	return c.Access(ctx)
}

func (c Checks) Ready(ctx context.Context) bool {
	return c.Schema != nil && c.Access != nil && c.Access(ctx) == nil
}

var ErrConfig = configerr.New("api")

func ValidateWrites(timeoutMillis int64, writes []postgres.WriteBudget) error {
	for _, w := range writes {
		if err := w.ValidateTimeout(timeoutMillis); err != nil {
			if errors.Is(err, budget.ErrTimeoutConflict) {
				return ErrConfig.Field("TimeoutMillis", configerr.Conflict)
			}
			return errors.Join(ErrConfig, err)
		}
	}
	return nil
}

type Mount[C any] func(*http.ServeMux, *pgxpool.Pool, C, *proc.Scope) (Checks, error)

func MainPublicHTTPS[C interface {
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
	return serve(ctx, profile, Config{Server: web.LocalServer(cfg.LocalConfig), Postgres: cfg.Postgres, Telemetry: cfg.Telemetry}, c, mount)
}

func serve[C any](ctx context.Context, p Profile, cfg Config, c C, mount Mount[C], options ...web.Option) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	switch {
	case p.Role == Reader && p.ReaderView == "":
		return ErrConfig.Field("ReaderView", configerr.Required)
	case p.Role != Reader && p.ReaderView != "":
		return ErrConfig.Field("ReaderView", configerr.Conflict)
	case p.Role == Reader && len(p.Writes) != 0:
		return ErrConfig.Field("Writes", configerr.Conflict)
	}
	if err := ValidateWrites(cfg.TimeoutMillis, p.Writes); err != nil {
		return err
	}
	opts := Options{
		Owner: p.Owner, ServiceName: p.ServiceName, StartupTimeout: p.StartupTimeout,
		Role: p.Role, Postgres: cfg.Postgres, Telemetry: cfg.Telemetry,
	}
	return Run(ctx, opts, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
		mux := http.NewServeMux()
		checks, err := mount(mux, pool, c, life)
		if err != nil {
			return nil, err
		}
		if p.Role == Reader {
			extra := checks.Access
			checks.Access = func(ctx context.Context) error {
				if err := postgres.CheckReaderAccess(ctx, pool, p.ReaderView); err != nil {
					return err
				}
				if extra != nil {
					return extra(ctx)
				}
				return nil
			}
		}
		if err := checks.Startup(startup); err != nil {
			return nil, err
		}
		return web.New(cfg.Server, mux, append(options, web.WithReady(checks.Ready))...)
	})
}
