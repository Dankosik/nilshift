package pgapi_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
)

func TestRunPreparedValidatesOptions(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := pgapi.Options{
		Role: pgapi.App, Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second,
		Postgres: fix.Config("orders", "orders_app"),
	}
	unexpected := func(*proc.Scope) (pgapi.BuildServer, error) {
		t.Fatal("prepared dependencies with invalid options")
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	noTimeout := opts
	noTimeout.StartupTimeout = 0
	if err := pgapi.RunPrepared(ctx, noTimeout, unexpected); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("zero startup timeout with a parent deadline = %v", err)
	}
	missing := opts
	missing.Role = ""
	if err := pgapi.RunPrepared(t.Context(), missing, unexpected); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("missing role = %v", err)
	}
	reader := opts
	reader.Role = pgapi.Reader
	reader.Postgres = fix.Config("orders", "orders_reader")
	err := pgapi.RunPrepared(t.Context(), reader, unexpected)
	if _, cause := pgapi.Failure(err); cause != "configuration_invalid component=api field=Role reason=unsupported" {
		t.Fatalf("reader without projection: %s", cause)
	}
	bad := opts
	bad.Postgres.PasswordFile = ""
	if err := pgapi.RunPrepared(t.Context(), bad, unexpected); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("startup = %v, want invalid pool configuration", err)
	}
	webhookWrongUser := opts
	webhookWrongUser.Role = pgapi.Webhook
	if err := pgapi.RunPrepared(t.Context(), webhookWrongUser, unexpected); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("webhook role with app user = %v, want postgres.ErrConfig", err)
	}
	webhookOpts := webhookWrongUser
	webhookOpts.Postgres = fix.Config("orders", "orders_webhook")
	if err := pgapi.RunPrepared(t.Context(), webhookOpts, func(*proc.Scope) (pgapi.BuildServer, error) {
		return func(_ context.Context, p *pgxpool.Pool, _ *proc.Scope) (*web.Server, error) {
			if p.Config().ConnConfig.User != "orders_webhook" {
				t.Errorf("webhook pool user = %q", p.Config().ConnConfig.User)
			}
			return nil, web.ErrTrust
		}, nil
	}); !errors.Is(err, web.ErrTrust) {
		t.Fatalf("webhook role startup = %v, want web.ErrTrust", err)
	}
}

func TestRunPreparedUnwindsPartialStartup(t *testing.T) {
	oteltest.IsolateGlobals(t)
	opts := pgapi.Options{
		Role: pgapi.App, Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second,
		Postgres: postgrestest.WriteFixture(t, "app-pass-canary\n").Config("orders", "orders_app"),
	}
	refused := errors.New("preparation refused")
	for _, test := range []struct {
		name       string
		prepareErr error
		build      bool
		buildErr   error
		want       error
	}{
		{name: "preparation refused", prepareErr: refused, want: refused},
		{name: "missing builder", want: configerr.ErrAssembly},
		{name: "missing server", build: true, want: configerr.ErrAssembly},
		{name: "build refused", build: true, buildErr: web.ErrTrust, want: web.ErrTrust},
	} {
		t.Run(test.name, func(t *testing.T) {
			var pool *pgxpool.Pool
			released := 0
			err := pgapi.RunPrepared(t.Context(), opts, func(life *proc.Scope) (pgapi.BuildServer, error) {
				if err := life.OnClose(func(context.Context) error {
					released++
					if pool != nil && postgrestest.IsClosedPool(t.Context(), pool) {
						t.Error("pool closed before releasing prepared dependencies")
					}
					return nil
				}); err != nil {
					return nil, err
				}
				if !test.build {
					return nil, test.prepareErr
				}
				return func(_ context.Context, p *pgxpool.Pool, buildScope *proc.Scope) (*web.Server, error) {
					pool = p
					if buildScope != life {
						t.Error("preparation and build did not share a scope")
					}
					return nil, test.buildErr
				}, nil
			})
			if !errors.Is(err, test.want) || released != 1 {
				t.Fatalf("startup = %v, want %v, released %d times", err, test.want, released)
			}
			if test.build && (pool == nil || !postgrestest.IsClosedPool(t.Context(), pool)) {
				t.Fatal("build failure left pool open")
			}
		})
	}
	t.Run("drain failure before pool", func(t *testing.T) {
		blocked := errors.New("client still in use")
		err := pgapi.RunPrepared(t.Context(), opts, func(life *proc.Scope) (pgapi.BuildServer, error) {
			if err := life.OnDrain(func(context.Context) error { return blocked }); err != nil {
				return nil, err
			}
			return nil, refused
		})
		failure, ok := errors.AsType[*proc.StartupError](err)
		if !ok || !errors.Is(failure.Primary, refused) {
			t.Fatalf("startup = %v, want preparation failure", err)
		}
		if !errors.Is(failure.Cleanup, proc.ErrDrain) || !errors.Is(failure.Cleanup, blocked) {
			t.Fatalf("cleanup = %v, want failed client drain", failure.Cleanup)
		}
	})
}

func TestRequiredCheckPanicUnwindsStartup(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := pgapi.Options{
		Owner: "orders", ServiceName: "orders-api", Role: pgapi.App, StartupTimeout: time.Second,
		Postgres: fix.Config("orders", "orders_app"),
	}
	var pool *pgxpool.Pool
	released := 0
	err := pgapi.Run(t.Context(), opts, func(_ context.Context, p *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
		pool = p
		t.Cleanup(p.Close)
		if err := life.OwnClose(func() { released++ }); err != nil {
			return nil, err
		}
		if err := life.Require(func(context.Context) error { panic("private-canary") }); err != nil {
			return nil, err
		}
		return web.New(web.LocalServer(service.LocalConfig{
			Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
		}), http.NewServeMux())
	})
	if !errors.Is(err, proc.ErrAssembly) || err.Error() != "assembly_failed" || released != 1 || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("check panic: err=%v released=%d pool=%p", err, released, pool)
	}
}

func TestRunUnwindsPartialStartup(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := pgapi.Options{
		Role: pgapi.App, Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second,
		Postgres: fix.Config("orders", "orders_app"),
	}
	var pool *pgxpool.Pool
	released := 0
	mount := func(ctx context.Context, p *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("startup checks did not receive a deadline")
		}
		pool = p
		if err := life.OnClose(func(cleanup context.Context) error {
			if ctx.Err() == nil || cleanup.Err() != nil {
				t.Errorf("startup = %v, cleanup = %v", ctx.Err(), cleanup.Err())
			}
			if postgrestest.IsClosedPool(t.Context(), p) {
				t.Error("pool closed before trust cleanup")
			}
			released++
			return nil
		}); err != nil {
			return nil, err
		}
		return nil, web.ErrTrust
	}
	bad := opts
	bad.Telemetry = &telemetry.Config{Enabled: true}
	if err := pgapi.Run(t.Context(), bad, mount); !errors.Is(err, telemetry.ErrConfig) || pool != nil {
		t.Fatalf("invalid telemetry must fail before mount, got %v", err)
	}
	if err := pgapi.Run(t.Context(), opts, mount); !errors.Is(err, web.ErrTrust) {
		t.Fatalf("expected mount failure, got %v", err)
	}
	if released != 1 || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatal("mount failure left application dependencies open")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := pgapi.Run(ctx, opts, func(startup context.Context, p *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
		cancel()
		return mount(startup, p, life)
	})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, web.ErrTrust) || released != 2 || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("canceled startup = %v, released %d times", err, released)
	}
	if phase, cause := pgapi.Failure(err); phase != "startup" || cause != "trust_unavailable" {
		t.Fatalf("canceled startup reported as %s %s", phase, cause)
	}
}

func TestFailureRetainsPostgresTargetAtStartupDeadline(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
	defer cancel()
	err := proc.CheckStartup(ctx, errors.Join(postgres.ErrTarget, errors.New("private database name")))
	if phase, cause := pgapi.Failure(err); phase != "startup" || cause != "postgres_target" {
		t.Fatalf("startup deadline with a rejected PostgreSQL target reported as %s %s", phase, cause)
	}
}

type ordersConfig struct {
	pgapi.LocalConfig
	validation error
}

func (c ordersConfig) Validate() error { return c.validation }

type localSettings struct {
	pgapi.LocalConfig
	Limit int
}

func (c *localSettings) Validate() error {
	if c.Limit < 1 {
		return configerr.New("orders").Field("Limit", configerr.OutOfRange)
	}
	return nil
}

func TestLocalProfileValidationBeforePool(t *testing.T) {
	profile := pgapi.Profile{Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second, Role: pgapi.App}
	cfg := ordersConfig{
		Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 600, MaxBytes: 4096, MaxConcurrent: 2,
	}
	run := func() error {
		return pgapi.RunLocal(t.Context(), profile, cfg, func(*http.ServeMux, *pgxpool.Pool, ordersConfig, *proc.Scope) (pgapi.Checks, error) {
			t.Fatal("invalid configuration reached mount")
			return pgapi.Checks{}, nil
		})
	}
	cfg.validation = errors.New("bad product configuration")
	if err := run(); !errors.Is(err, cfg.validation) || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("product settings = %v", err)
	}
	cfg.validation = nil
	cfg.ListenOn = "0.0.0.0:1234"
	if _, cause := pgapi.Failure(run()); cause != "configuration_invalid component=server field=ListenOn reason=invalid" {
		t.Fatal(cause)
	}
	cfg.ListenOn = "127.0.0.1:1234"
	profile.Writes = []postgres.WriteBudget{postgres.DefaultWriteBudget()}
	if _, cause := pgapi.Failure(run()); cause != "configuration_invalid component=api field=TimeoutMillis reason=conflict" {
		t.Fatal(cause)
	}
	cfg.TimeoutMillis++
	if err := run(); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("valid budget did not reach pool validation: %v", err)
	}
	profile.ReaderView = "cards"
	if _, cause := pgapi.Failure(run()); cause != "configuration_invalid component=api field=ReaderView reason=conflict" {
		t.Fatal(cause)
	}
	profile.Role = pgapi.Reader
	if _, cause := pgapi.Failure(run()); cause != "configuration_invalid component=api field=Writes reason=conflict" {
		t.Fatal(cause)
	}
	profile.Writes = nil
	profile.ReaderView = ""
	if _, cause := pgapi.Failure(run()); cause != "configuration_invalid component=api field=ReaderView reason=required" {
		t.Fatal(cause)
	}
}

func TestLocalProfileRequiresAccessBeforeServing(t *testing.T) {
	oteltest.IsolateGlobals(t)
	profile := pgapi.Profile{Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second, Role: pgapi.App}
	cfg := localSettings{
		Limit:   10,
		Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
		Postgres: postgrestest.WriteFixture(t, "app-pass-canary\n").Config("orders", "orders_app"),
	}
	denied := errors.New("access denied")
	base := cfg.LocalConfig
	if err := base.Validate(); err != nil {
		t.Fatalf("valid local config: %v", err)
	}
	base.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "127.0.0.1:4318", SampleRatio: 1, CAFile: cfg.Postgres.CAFile}
	if err := base.Validate(); err != nil {
		t.Fatalf("valid local telemetry: %v", err)
	}
	badBaseListen := cfg.LocalConfig
	badBaseListen.ListenOn = "0.0.0.0:1234"
	if err := badBaseListen.Validate(); !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("invalid local listen: %v", err)
	}
	badBaseTelemetry := cfg.LocalConfig
	badBaseTelemetry.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := badBaseTelemetry.Validate(); !errors.Is(err, telemetry.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("invalid local telemetry: %v", err)
	}
	badLimit, public, badTelemetry := cfg, cfg, cfg
	badLimit.Limit = 0
	public.ListenOn = "0.0.0.0:1234"
	badTelemetry.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	for _, invalid := range []localSettings{badLimit, public, badTelemetry} {
		err := pgapi.RunLocal(t.Context(), profile, invalid, func(*http.ServeMux, *pgxpool.Pool, localSettings, *proc.Scope) (pgapi.Checks, error) {
			t.Fatal("mounted with invalid settings")
			return pgapi.Checks{}, nil
		})
		if !errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("invalid settings: %v", err)
		}
	}
	allow := func(context.Context) error { return nil }
	refuse := func(context.Context) error { return denied }
	for _, tc := range []struct {
		checks pgapi.Checks
		want   error
	}{
		{pgapi.Checks{Schema: allow}, configerr.ErrAssembly},
		{pgapi.Checks{Access: allow}, configerr.ErrAssembly},
		{pgapi.Checks{Schema: refuse, Access: allow}, denied},
		{pgapi.Checks{Schema: allow, Access: refuse}, denied},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		err := pgapi.RunLocal(ctx, profile, cfg, func(_ *http.ServeMux, _ *pgxpool.Pool, got localSettings, _ *proc.Scope) (pgapi.Checks, error) {
			if got.Limit != cfg.Limit {
				t.Fatalf("mount received limit %d", got.Limit)
			}
			return tc.checks, nil
		})
		cancel()
		if !errors.Is(err, tc.want) {
			t.Fatalf("access check = %v, want %v", err, tc.want)
		}
	}
}

func TestCleanupSharesOneDeadline(t *testing.T) {
	oteltest.IsolateGlobals(t)
	log, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	stderr := os.Stderr
	os.Stderr = log
	defer func() { os.Stderr = stderr }()
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := pgapi.Options{
		Role: pgapi.App, Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second,
		Postgres: fix.Config("orders", "orders_app"),
	}
	release := make(chan struct{})
	defer close(release)
	done := make(chan error, 1)
	go func() {
		done <- pgapi.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
			t.Cleanup(pool.Close)
			if err := life.OnClose(func(context.Context) error { <-release; return nil }); err != nil {
				return nil, err
			}
			return nil, web.ErrTrust
		})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, proc.ErrCleanupTimeout) || !errors.Is(err, web.ErrTrust) {
			t.Fatalf("expected cleanup timeout with original startup error, got %v", err)
		}
		if phase, cause := pgapi.Failure(err); phase != "startup" || cause != "trust_unavailable" {
			t.Errorf("phase=%s cause=%s", phase, cause)
		}
		if got, err := os.ReadFile(log.Name()); err != nil || string(got) != "orders phase=release_timeout acquired=0\n" {
			t.Fatalf("release timeout diagnostic = %q, %v", got, err)
		}
	case <-time.After(2 * web.CleanupTimeout):
		t.Fatal("cleanup waited beyond shutdown budget")
	}
}
