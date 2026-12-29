package browserapi

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/internal/trustassembly"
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
	Home        http.Handler
	Accounts    func(*pgxpool.Pool) browser.Accounts
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Mount       func(*http.ServeMux, *pgxpool.Pool, service.Server) error
}

func (s Site) Main(opts Options) {
	pgapi.Command(opts.Owner, func(ctx context.Context, c Config) error { return s.run(ctx, opts, c) })
}

func (s Site) Run(ctx context.Context, opts Options, c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return s.run(ctx, opts, c)
}

func (s Site) run(ctx context.Context, opts Options, c Config) error {
	cfg, err := c.loadSessionConfig()
	if err != nil {
		return err
	}
	tls, err := web.PrepareTLS(c.TLS)
	if err != nil {
		return err
	}
	return pgapi.RunPrepared(ctx, pgapi.Options{
		Owner:          opts.Owner,
		ServiceName:    opts.ServiceName,
		StartupTimeout: opts.StartupTimeout,
		Role:           pgapi.App,
		Postgres:       c.Postgres,
		Telemetry:      c.Telemetry,
	}, func(life *proc.Scope) (pgapi.BuildServer, error) {
		trust, err := trustassembly.AttachTrust(life, c.Identity.TrustSource)
		if err != nil {
			return nil, err
		}
		return func(start context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
			server, err := s.server(c.Server, cfg, trust, pool, tls)
			if err != nil {
				return nil, err
			}
			if _, err := trust.Endpoints(start); err != nil {
				return nil, web.ErrTrust
			}
			return server, life.Require(s.access(pool))
		}, nil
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
	server.AddReadinessCheck(s.access(pool))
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
	var product http.Handler = mux
	if c.MaxBytes < browser.BackchannelMaxBytes {
		product = limitBody(mux, c.MaxBytes)
		c.MaxBytes = browser.BackchannelMaxBytes
	}
	handler := auth.Handler(product)
	if s.Home != nil {
		handler = withHome(s.Home, handler)
	}
	return web.New(c, handler, options...)
}

func limitBody(next http.Handler, limit int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && r.Body != http.NoBody {
			r.Body = http.MaxBytesReader(w, r.Body, limit)
		}
		next.ServeHTTP(w, r)
	})
}

func withHome(home, protected http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) && r.URL.EscapedPath() == "/" {
			r.Pattern = "GET /{$}"
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Referrer-Policy", "no-referrer")
			if web.NoBody(w, r) {
				home.ServeHTTP(w, r)
			}
			return
		}
		protected.ServeHTTP(w, r)
	})
}
