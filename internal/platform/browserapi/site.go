package browserapi

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type Options struct {
	Owner          string
	ServiceName    string
	StartupTimeout time.Duration
}

type Site struct {
	Accounts    func(*pgxpool.Pool) browser.Accounts
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Mount       func(*http.ServeMux, *pgxpool.Pool, service.Server) error
}

func (s Site) Main(opts Options) {
	pgapi.Command(opts.Owner, func(ctx context.Context, c Config) error { return s.Run(ctx, opts, c) })
}

func (s Site) Run(ctx context.Context, opts Options, c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	cfg, err := c.session()
	if err != nil {
		return err
	}
	tls, err := web.PrepareTLS(c.TLS)
	if err != nil {
		return err
	}
	var trust *identity.Trust
	return pgapi.Run(ctx, pgapi.Options{
		Owner: opts.Owner, ServiceName: opts.ServiceName, StartupTimeout: opts.StartupTimeout,
		Role: pgapi.App, Postgres: c.Postgres, Telemetry: c.Telemetry,
		Prepare: func(life *proc.Scope) error {
			var err error
			trust, err = identity.OpenTrust(c.Identity.TrustSource)
			if err != nil {
				return err
			}
			if err := life.OnClose(func(context.Context) error {
				trust.Close()
				return nil
			}); err != nil {
				trust.Close()
				return err
			}
			return nil
		},
	}, func(start context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
		server, err := s.server(c.Server, cfg, trust, pool, tls)
		if err != nil {
			return nil, err
		}
		ep, err := trust.Endpoints(start)
		if err != nil || ep.AuthURL == "" || ep.TokenURL == "" || trust.Ready(start) != nil {
			return nil, web.ErrTrust
		}
		return server, life.Require(s.access(pool))
	})
}

func (s Site) Local(c service.LocalConfig, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	server, err := s.server(web.LocalServer(c), cfg, trust, pool)
	if err != nil {
		return nil, err
	}
	server.Require(s.access(pool))
	return server, nil
}

func (s Site) access(pool *pgxpool.Pool) func(context.Context) error {
	return func(ctx context.Context) error {
		err := browser.CheckAccess(ctx, pool)
		if err == nil {
			err = s.CheckAccess(ctx, pool)
		}
		return postgres.RequiredAccessError(ctx, err)
	}
}

func (s Site) server(c service.Server, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool, options ...web.Option) (*web.Server, error) {
	if s.Accounts == nil || s.Mount == nil || s.CheckAccess == nil || pool == nil {
		return nil, configerr.ErrAssembly
	}
	auth, err := browser.New(cfg, trust, pool, s.Accounts(pool))
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	if err := s.Mount(mux, pool, c); err != nil {
		return nil, err
	}
	return web.New(c, auth.Handler(mux), append(options, web.WithNoStore())...)
}
