// Package browserapi provides a Layer 2 runner for PostgreSQL-backed web
// applications using OIDC browser sessions, encrypted cookies, and backchannel
// logout from identity/browser.
//
// Startup loads client secret and cookie key files, verifies OIDC discovery
// endpoints (returning web.ErrTrust on failure), and registers combined
// browser-session and product PostgreSQL readiness checks.
package browserapi

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
)

// Options configures process identity and startup timeout for Main and Run.
type Options struct {
	// Owner identifies the executable in stderr lifecycle diagnostics.
	Owner string
	// ServiceName is the OpenTelemetry service name.
	ServiceName string
	// StartupTimeout bounds startup assembly, OIDC discovery, and DB checks.
	StartupTimeout time.Duration
}

// Site supplies the product handlers, account adapter, and database access
// check wired into a browserapi server.
type Site struct {
	// Home optionally serves unauthenticated GET and HEAD requests to "/" with
	// Cache-Control: no-store, Referrer-Policy: no-referrer, and no body.
	Home http.Handler
	// Accounts maps verified OIDC subjects to product accounts during login.
	Accounts browser.Accounts
	// CheckAccess verifies required product database access at startup and on
	// /readyz alongside browser.CheckAccess; must be non-nil.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// Mount registers product HTTP routes behind browser session protection;
	// must be non-nil. When Server.MaxBytes is below browser.BackchannelMaxBytes,
	// product routes remain capped at Server.MaxBytes while the outer server
	// accepts backchannel logout payloads.
	Mount func(*http.ServeMux, *pgxpool.Pool, service.Server) error
}

// Main is the CLI entry point for a browser-session HTTPS application backed
// by PostgreSQL. It loads Config via -f and handles SIGINT/SIGTERM.
func Main(opts Options, site Site) {
	pgapi.Command(opts.Owner, func(ctx context.Context, c Config) error { return site.run(ctx, opts, c) })
}

// Run validates c, loads secret and cookie key files, verifies OIDC discovery
// and PostgreSQL access, and serves HTTPS until ctx is canceled or an error
// occurs.
func Run(ctx context.Context, opts Options, c Config, site Site) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return site.run(ctx, opts, c)
}

func (s Site) run(ctx context.Context, opts Options, c Config) error {
	if s.Mount == nil || s.CheckAccess == nil {
		return configerr.ErrAssembly
	}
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

// Local constructs a loopback-only *web.Server wired with browser sessions and
// combined browser + product PostgreSQL readiness checks for local development
// and integration tests. Callers own the lifecycle of trust, pool, and serving.
func Local(c service.LocalConfig, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool, site Site) (*web.Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	server, err := site.server(web.LocalServer(c), cfg, trust, pool)
	if err != nil {
		return nil, err
	}
	server.AddReadinessCheck(site.access(pool))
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
	if s.Mount == nil || s.CheckAccess == nil {
		return nil, configerr.ErrAssembly
	}
	auth, err := browser.New(cfg, trust, pool, s.Accounts)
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
