package host_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/invitationshttp"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/jobs/mailapi"
	"example.com/backend/tests/integration/invitations/jobs/producer"
)

const (
	path      = "/v1/invitations"
	bodyLimit = 512
)

var tokenProfile = identity.Profile{ClientID: "team-web", Audience: "team-api"}

type endpoint struct {
	name, url string
	handler   http.Handler
	client    *http.Client
}

type native struct {
	compact   *invitations.Service
	full      svc.Invitations
	pool      *pgxpool.Pool
	resources *proc.Resources
}

func hostPool(t *testing.T, ctx context.Context, db postgres.Config) *pgxpool.Pool {
	t.Helper()
	params := url.Values{
		"sslmode": {"verify-full"}, "sslrootcert": {db.CAFile}, "sslcertmode": {"disable"},
		"require_auth": {"scram-sha-256"}, "passfile": {""}, "application_name": {"kratos"},
		"lock_timeout": {"75ms"}, "statement_timeout": {"250ms"}, "idle_in_transaction_session_timeout": {"2s"},
	}
	dsn := url.URL{Scheme: "postgres", Host: db.Address, User: url.User(db.User), Path: "/" + db.Database, RawQuery: params.Encode()}
	cfg, err := pgxpool.ParseConfig(dsn.String())
	check(t, err)
	cfg.ConnConfig.Password, err = secretfile.Read(db.PasswordFile)
	check(t, err)
	cfg.ConnConfig.ConnectTimeout = time.Second
	cfg.MaxConns = 3
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if conn.PgConn().ParameterStatus("application_name") != "kratos" {
			return postgres.ErrTarget
		}
		return postgres.CheckAppSession(ctx, conn, "invitations")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	return pool
}

func openMux(t *testing.T, ctx context.Context, pool *pgxpool.Pool, team string, full bool) (*http.ServeMux, *proc.Resources) {
	t.Helper()
	mux, resources, err := proc.Open(ctx, time.Second, func(ctx context.Context, life *proc.Scope) (*http.ServeMux, error) {
		var api bearerapi.API
		var err error
		if full {
			var cfg app.Config
			cfg.TeamID, cfg.MaxBytes, cfg.TimeoutMillis = team, bodyLimit, 2000
			api, err = mailapi.Mount()(pool, cfg, life)
		} else {
			var cfg invitationshttp.Config
			cfg.TeamID, cfg.MaxBytes, cfg.TimeoutMillis = team, bodyLimit, 2000
			api, err = invitationshttp.Mount(pool, cfg, life)
		}
		if err != nil {
			return nil, err
		}
		if err := api.Schema(ctx); err != nil {
			return nil, err
		}
		if err := life.Require(api.Access); err != nil {
			return nil, err
		}
		return bearer.Protect(api.Routes...)
	})
	check(t, err)
	return mux, resources
}

func startHosts(t *testing.T, ctx context.Context, db postgres.Config, issuer *bearertest.Issuer, team string, full bool) (native, []endpoint) {
	t.Helper()
	authenticate := func() (func(http.Handler) http.Handler, error) {
		if full {
			return bearer.Bearer(issuer.Trust(t), tokenProfile, app.Options().Scope)
		}
		return bearer.BearerForRoutes(issuer.Trust(t), tokenProfile)
	}
	pool, err := postgres.NewPool(ctx, "invitations", db)
	check(t, err)
	mux, resources := openMux(t, ctx, pool, team, full)
	auth, err := authenticate()
	check(t, err)
	server := httptest.NewUnstartedServer(nil)
	standard, err := web.New(service.Server{
		ListenOn: server.Listener.Addr().String(), TimeoutMillis: 2000, MaxConcurrent: 8,
		MaxBytes: bodyLimit, ShutdownWaitMillis: 5000,
	}, auth(mux))
	check(t, err)
	standard.AddReadinessCheck(resources.CheckAccess)
	server.Config.Handler = standard
	server.StartTLS()
	drain(t, resources, pool, func(context.Context) error { server.Close(); return nil })
	entries := []endpoint{{"standard", server.URL, standard, server.Client()}}

	h := native{pool: hostPool(t, ctx, db)}
	if full {
		h.full, h.resources, err = svc.WithMail(producer.Attach).Open(ctx, h.pool)
	} else {
		h.compact, h.resources, err = proc.Open(ctx, time.Second, func(ctx context.Context, life *proc.Scope) (*invitations.Service, error) {
			s, err := invitations.Attach(life, h.pool, team, 2000)
			if err != nil {
				return nil, err
			}
			checks := invitations.Checks(h.pool)
			if err := checks.Schema(ctx); err != nil {
				return nil, err
			}
			return s, life.Require(checks.Access)
		})
	}
	check(t, err)
	start := func(name string, pool *pgxpool.Pool, resources *proc.Resources, register func(*khttp.Server)) {
		t.Helper()
		external, err := authenticate()
		check(t, err)
		lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
		check(t, err)
		s := khttp.NewServer(khttp.Listener(lis), khttp.Timeout(0), khttp.StrictSlash(false),
			khttp.TLSConfig(&tls.Config{Certificates: server.TLS.Certificates, MinVersion: tls.VersionTLS13}),
			khttp.RequestDecoder(func(r *http.Request, dst any) error {
				t.Errorf("%s bound the body with Kratos before the product decoder", name)
				return khttp.DefaultRequestDecoder(r, dst)
			}),
			khttp.NotFoundHandler(http.NotFoundHandler()))
		s.ReadTimeout, s.WriteTimeout = 2*time.Second, 3*time.Second
		s.Handle("/host", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := pool.Ping(r.Context()); err != nil {
				web.Problem(w, http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		register(s)
		protected, err := web.APIHandler(external(s.Handler))
		check(t, err)
		s.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			protected.ServeHTTP(w, r.WithContext(ctx))
		})
		done := make(chan error, 1)
		go func() { done <- s.Start(context.WithoutCancel(ctx)) }()
		drain(t, resources, pool, func(ctx context.Context) error {
			if err := s.Shutdown(ctx); err != nil {
				return err
			}
			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		entries = append(entries, endpoint{name, "https://" + lis.Addr().String(), s, server.Client()})
	}
	start("native", h.pool, h.resources, func(s *khttp.Server) {
		if full {
			registerFull(t, s, team, h.full)
		} else {
			registerCompact(s, h.compact)
		}
	})
	mounted := hostPool(t, ctx, db)
	branch, borrowed := openMux(t, ctx, mounted, team, full)
	start("mounted", mounted, borrowed, func(s *khttp.Server) {
		s.Handle(path, branch)
		s.HandlePrefix(path+"/", branch)
	})
	return h, entries
}

func drain(t *testing.T, resources *proc.Resources, pool *pgxpool.Pool, stop func(context.Context) error) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		resources.Stop()
		if !errors.Is(resources.CheckAccess(ctx), context.Canceled) {
			t.Error("draining service still ready")
		}
		check(t, stop(ctx))
		check(t, resources.Close(ctx))
		check(t, pool.Ping(ctx))
		check(t, postgres.ClosePool(ctx, pool))
	})
}
