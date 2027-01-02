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
	"slices"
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

// Options configures process identity, optional default configuration path,
// startup timeout, and write timeout budgets for Main and Run.
type Options struct {
	// Owner identifies the executable in stderr lifecycle diagnostics.
	Owner string
	// ServiceName is the OpenTelemetry service name.
	ServiceName string
	// ConfigFile optionally sets the default YAML config path for Main
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	// StartupTimeout bounds startup assembly, OIDC discovery, and DB checks.
	StartupTimeout time.Duration
	// Writes lists write budgets that must fit within Config.TimeoutMillis.
	Writes []postgres.WriteBudget
}

// Site supplies the product handlers, account adapter, optional HTTP
// middleware, optional startup schema check, and database access check wired
// into a browserapi server.
type Site[C Settings] struct {
	// Home optionally serves unauthenticated GET and HEAD requests to "/" with
	// Cache-Control: no-store, Referrer-Policy: no-referrer, and no body.
	Home http.Handler
	// Accounts maps verified OIDC subjects to product accounts during login and
	// on every protected request; Accounts.Lookup must be non-nil.
	Accounts browser.Accounts
	// CheckSchema optionally verifies product schema state once at startup
	// before CheckAccess and OIDC discovery; it is not repeated on /readyz.
	CheckSchema func(context.Context, *pgxpool.Pool) error
	// CheckAccess verifies required product database access at startup and on
	// /readyz alongside browser.CheckAccess; must be non-nil.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// Middleware optionally wraps the site handler inside admission, /livez and
	// /readyz probes, timeouts, body limits, panic recovery, and telemetry, and
	// outside browser authentication and Home (for example, to add security or
	// CORS headers). Returning a nil handler fails startup with
	// configerr.ErrAssembly.
	Middleware func(http.Handler) http.Handler
	// Mount registers product HTTP routes behind browser session protection and
	// attaches process-owned resources to *proc.Scope; must be non-nil. When
	// Server.MaxBytes is below browser.BackchannelMaxBytes, product routes
	// remain capped at Server.MaxBytes while the outer server accepts
	// backchannel logout payloads.
	Mount func(*http.ServeMux, *pgxpool.Pool, C, *proc.Scope) error
}

func (s Site[C]) incomplete() bool {
	return s.Mount == nil || s.CheckAccess == nil || s.Accounts.Lookup == nil
}

// Main is the CLI entry point for a browser-session HTTPS application backed
// by PostgreSQL. It loads strict YAML configuration C (defaulting to
// opts.ConfigFile when non-empty, overridable via -f) and handles
// SIGINT/SIGTERM.
func Main[C Settings](opts Options, site Site[C]) {
	pgapi.Command(opts.Owner, opts.ConfigFile, func(ctx context.Context, c C) error { return site.run(ctx, opts, c) })
}

// Run validates c (including service.ValidateConfig, embedded Config checks,
// and opts.Writes), loads secret and cookie key files, verifies OIDC discovery
// and PostgreSQL schema/access, and serves HTTPS until ctx is canceled or an
// error occurs.
func Run[C Settings](ctx context.Context, opts Options, c C, site Site[C]) error {
	if site.incomplete() {
		return configerr.ErrAssembly
	}
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return site.run(ctx, opts, c)
}

func (s Site[C]) run(ctx context.Context, opts Options, c C) error {
	if s.incomplete() {
		return configerr.ErrAssembly
	}
	base := c.base()
	if err := pgapi.ValidateWrites(base.TimeoutMillis, opts.Writes); err != nil {
		return err
	}
	cfg, err := base.Identity.loadBrowserConfig()
	if err != nil {
		return err
	}
	tls, err := web.PrepareTLS(base.TLS)
	if err != nil {
		return err
	}
	pgOpts := pgapi.Options{
		Owner:          opts.Owner,
		ServiceName:    opts.ServiceName,
		StartupTimeout: opts.StartupTimeout,
		Role:           pgapi.App,
		Postgres:       base.Postgres,
		Telemetry:      base.Telemetry,
	}
	return pgapi.RunPrepared(ctx, pgOpts, func(life *proc.Scope) (pgapi.BuildServer, error) {
		trust, err := trustassembly.AttachTrust(life, base.Identity.TrustSource)
		if err != nil {
			return nil, err
		}
		return func(start context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*web.Server, error) {
			if s.CheckSchema != nil {
				if err := postgres.RequiredAccessError(start, s.CheckSchema(start, pool)); err != nil {
					return nil, err
				}
			}
			server, err := s.server(c, cfg, trust, pool, life, tls)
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

// Local constructs a loopback-only *web.Server and its *proc.Resources wired
// with browser sessions and combined scoped resource, browser, and product
// readiness checks for local development and integration tests. Callers own
// closing the returned *proc.Resources alongside trust and pool; site.Mount
// receives a Config populated with the resolved local Server and a live
// *proc.Scope. Site.CheckSchema runs only in Main and Run and is not invoked
// by synchronous Local.
func Local(c service.LocalConfig, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool, site Site[Config]) (*web.Server, *proc.Resources, error) {
	if err := c.Validate(); err != nil {
		return nil, nil, err
	}
	var server *web.Server
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var buildErr error
		server, buildErr = site.server(Config{Server: web.LocalServer(c)}, cfg, trust, pool, life)
		return buildErr
	})
	if err != nil {
		cleanup, cancel := proc.CleanupContext(context.Background(), time.Time{}, web.CleanupTimeout)
		defer cancel()
		return nil, nil, proc.StartupResult(err, resources.Close(cleanup))
	}
	server.AddReadinessCheck(resources.CheckAccess)
	server.AddReadinessCheck(site.access(pool))
	return server, resources, nil
}

func (s Site[C]) access(pool *pgxpool.Pool) func(context.Context) error {
	return func(ctx context.Context) error {
		err := browser.CheckAccess(ctx, pool)
		if err == nil {
			err = s.CheckAccess(ctx, pool)
		}
		return postgres.RequiredAccessError(ctx, err)
	}
}

func (s Site[C]) server(c C, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool, life *proc.Scope, options ...web.Option) (*web.Server, error) {
	if s.incomplete() {
		return nil, configerr.ErrAssembly
	}
	auth, err := browser.New(cfg, trust, pool, s.Accounts)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	if err := s.Mount(mux, pool, c, life); err != nil {
		return nil, err
	}
	srvCfg := c.base().Server
	var product http.Handler = mux
	if srvCfg.MaxBytes < browser.BackchannelMaxBytes {
		product = limitBody(mux, srvCfg.MaxBytes)
		srvCfg.MaxBytes = browser.BackchannelMaxBytes
	}
	handler := auth.Handler(product)
	if !web.MissingHandler(s.Home) {
		handler = withHome(s.Home, handler)
	}
	allOpts := slices.Concat(options, []web.Option{web.WithMiddleware(s.Middleware)})
	return web.New(srvCfg, handler, allOpts...)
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
