package pgapi_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
)

func TestConfigValidation(t *testing.T) {
	t.Parallel()

	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	validLocal := pgapi.LocalConfig{
		Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2,
		Postgres:  fix.Config("orders", "orders_app"),
		Telemetry: &telemetry.Config{Enabled: true, Endpoint: "127.0.0.1:4318", SampleRatio: 1, CAFile: fix.CAFile},
	}
	if err := validLocal.Validate(); err != nil {
		t.Fatalf("valid LocalConfig rejected: %v", err)
	}
	badLocalTel := validLocal
	badLocalTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := badLocalTel.Validate(); !errors.Is(err, telemetry.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("invalid LocalConfig telemetry: %v", err)
	}

	validHTTPS := pgapi.Config{
		ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 2,
	}
	if err := validHTTPS.Validate(); err != nil {
		t.Fatalf("valid Config rejected: %v", err)
	}
	badShutdown := validHTTPS
	badShutdown.ShutdownWaitMillis = 4500
	if d, ok := configerr.Details(badShutdown.Validate()); !ok || d.Field != "ShutdownWaitMillis" {
		t.Fatalf("invalid Config shutdown: %+v", d)
	}
	badHTTPSTel := validHTTPS
	badHTTPSTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := badHTTPSTel.Validate(); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("invalid Config telemetry = %v, want telemetry.ErrConfig", err)
	}
}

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
	if err := pgapi.RunPrepared(t.Context(), reader, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil prepare with reader role = %v, want ErrAssembly", err)
	}
	err := pgapi.RunPrepared(t.Context(), reader, unexpected)
	if _, cause := pgapi.Failure(err); cause != "configuration_invalid component=api field=Role reason=unsupported" {
		t.Fatalf("reader without projection: %s", cause)
	}
	stopped, stop := context.WithCancel(t.Context())
	stop()
	if err := pgapi.RunPrepared(stopped, opts, unexpected); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled before startup = %v, want context.Canceled", err)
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
	t.Run("invalid_telemetry_fails_before_mount", func(t *testing.T) {
		bad := opts
		bad.Telemetry = &telemetry.Config{Enabled: true}
		if err := pgapi.Run(t.Context(), bad, func(context.Context, *pgxpool.Pool, *proc.Scope) (*web.Server, error) {
			t.Fatal("mounted with invalid telemetry")
			return nil, nil
		}); !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid telemetry = %v, want telemetry.ErrConfig", err)
		}
	})
	t.Run("canceled_build_preserves_cause_and_unwinds", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var pool *pgxpool.Pool
		released := 0
		err := pgapi.Run(ctx, opts, func(startup context.Context, p *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
			if _, ok := startup.Deadline(); !ok {
				t.Error("startup checks did not receive a deadline")
			}
			pool = p
			if err := life.OnClose(func(cleanup context.Context) error {
				if startup.Err() == nil || cleanup.Err() != nil {
					t.Errorf("startup = %v, cleanup = %v", startup.Err(), cleanup.Err())
				}
				if postgrestest.IsClosedPool(t.Context(), p) {
					t.Error("pool closed before cleanup")
				}
				released++
				return nil
			}); err != nil {
				return nil, err
			}
			cancel()
			return nil, web.ErrTrust
		})
		if !errors.Is(err, context.Canceled) || !errors.Is(err, web.ErrTrust) || released != 1 || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
			t.Fatalf("canceled startup = %v, released %d times", err, released)
		}
		if phase, cause := pgapi.Failure(err); phase != "startup" || cause != "trust_unavailable" {
			t.Fatalf("canceled startup reported as %s %s", phase, cause)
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
	t.Parallel()

	profile := pgapi.Profile{Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second, Role: pgapi.App}
	cfg := ordersConfig{
		Profile: "local", ListenOn: "127.0.0.1:1234", TimeoutMillis: 600, MaxBytes: 4096, MaxConcurrent: 2,
	}
	if err := pgapi.RunLocal[ordersConfig](t.Context(), profile, ordersConfig{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("RunLocal nil mount with invalid config = %v, want ErrAssembly", err)
	}
	run := func() error {
		return pgapi.RunLocal(t.Context(), profile, cfg, func(*http.ServeMux, *pgxpool.Pool, ordersConfig, *proc.Scope) (postgres.Checks, error) {
			t.Fatal("invalid configuration reached mount")
			return postgres.Checks{}, nil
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
	badTelemetry := cfg
	badTelemetry.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := pgapi.RunLocal(t.Context(), profile, badTelemetry, func(*http.ServeMux, *pgxpool.Pool, localSettings, *proc.Scope) (postgres.Checks, error) {
		t.Fatal("mounted with invalid telemetry")
		return postgres.Checks{}, nil
	}); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("invalid telemetry RunLocal: %v", err)
	}
	allow := func(context.Context) error { return nil }
	refuse := func(context.Context) error { return denied }
	for _, tc := range []struct {
		name   string
		checks postgres.Checks
		want   error
	}{
		{"missing_access", postgres.Checks{Schema: allow}, configerr.ErrAssembly},
		{"missing_schema", postgres.Checks{Access: allow}, configerr.ErrAssembly},
		{"schema_refused", postgres.Checks{Schema: refuse, Access: allow}, denied},
		{"access_refused", postgres.Checks{Schema: allow, Access: refuse}, denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := pgapi.RunLocal(ctx, profile, cfg, func(_ *http.ServeMux, _ *pgxpool.Pool, got localSettings, _ *proc.Scope) (postgres.Checks, error) {
				if got.Limit != cfg.Limit {
					t.Fatalf("mount received limit %d", got.Limit)
				}
				return tc.checks, nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("access check = %v, want %v", err, tc.want)
			}
		})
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

type httpsOrdersConfig struct {
	pgapi.Config
	Region string
}

func (c httpsOrdersConfig) Validate() error {
	if c.Region == "" {
		return configerr.New("orders").Field("Region", configerr.Required)
	}
	return nil
}

func TestRunPublicHTTPSValidationBeforePool(t *testing.T) {
	t.Parallel()

	profile := pgapi.Profile{Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second, Role: pgapi.App}
	cfg := httpsOrdersConfig{
		ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 2,
		Region: "eu",
	}
	mount := func(*http.ServeMux, *pgxpool.Pool, httpsOrdersConfig, *proc.Scope) (postgres.Checks, error) {
		t.Fatal("invalid HTTPS configuration reached mount")
		return postgres.Checks{}, nil
	}
	badRegion := cfg
	badRegion.Region = ""
	if d, ok := configerr.Details(pgapi.RunPublicHTTPS(t.Context(), profile, badRegion, mount)); !ok || d.Component != "orders" || d.Field != "Region" {
		t.Fatalf("invalid product field = %+v", d)
	}
	badShutdown := cfg
	badShutdown.ShutdownWaitMillis = 4500
	if d, ok := configerr.Details(pgapi.RunPublicHTTPS(t.Context(), profile, badShutdown, mount)); !ok || d.Field != "ShutdownWaitMillis" {
		t.Fatalf("invalid shutdown = %+v", d)
	}
	badTel := cfg
	badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
	if err := pgapi.RunPublicHTTPS(t.Context(), profile, badTel, mount); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("invalid telemetry = %v, want telemetry.ErrConfig", err)
	}
	if err := pgapi.RunPublicHTTPS[httpsOrdersConfig](t.Context(), profile, httpsOrdersConfig{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("RunPublicHTTPS nil mount = %v, want ErrAssembly", err)
	}
	if err := pgapi.RunPublicHTTPSPrepared[httpsOrdersConfig](t.Context(), profile, httpsOrdersConfig{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("RunPublicHTTPSPrepared nil prepare = %v, want ErrAssembly", err)
	}
	zeroTimeout := profile
	zeroTimeout.StartupTimeout = 0
	if err := pgapi.RunPublicHTTPS(t.Context(), zeroTimeout, cfg, mount); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("zero startup timeout before TLS = %v, want ErrAssembly", err)
	}
	badRole := profile
	badRole.Role = ""
	if d, ok := configerr.Details(pgapi.RunPublicHTTPS(t.Context(), badRole, cfg, mount)); !ok || d.Component != "postgres" || d.Field != "Role" {
		t.Fatalf("invalid role before TLS = %+v", d)
	}
	badReader := profile
	badReader.Role = pgapi.Reader
	if d, ok := configerr.Details(pgapi.RunPublicHTTPS(t.Context(), badReader, cfg, mount)); !ok || d.Field != "ReaderView" {
		t.Fatalf("reader profile without view before TLS = %+v", d)
	}
	badWrites := profile
	badWrites.Writes = []postgres.WriteBudget{postgres.DefaultWriteBudget()}
	shortTimeout := cfg
	shortTimeout.TimeoutMillis = 200
	if d, ok := configerr.Details(pgapi.RunPublicHTTPS(t.Context(), badWrites, shortTimeout, mount)); !ok || d.Field != "TimeoutMillis" {
		t.Fatalf("write budget conflict before TLS = %+v", d)
	}
	if d, ok := configerr.Details(pgapi.RunPublicHTTPS(t.Context(), profile, cfg, mount)); !ok || d.Field != "CertFile" {
		t.Fatalf("missing TLS = %+v", d)
	}

	pki := peertest.WriteStandardPKI(t, time.Now())
	fix := postgrestest.WriteFixture(t, "app-pass\n")
	withTLS := cfg
	withTLS.TLS = web.TLS{CertFile: filepath.Join(pki, "server.pem"), KeyFile: filepath.Join(pki, "server.key")}
	withTLS.Postgres = fix.Config("orders", "orders_app")
	withTLS.Postgres.PasswordFile = ""
	if err := pgapi.RunPublicHTTPS(t.Context(), profile, withTLS, mount); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("RunPublicHTTPS past TLS with invalid postgres = %v, want postgres.ErrConfig", err)
	}

	withTLS.Postgres = fix.Config("orders", "orders_app")
	prepErr := errors.New("prepare failed")
	unwound := false
	err := pgapi.RunPublicHTTPSPrepared(t.Context(), profile, withTLS, func(c httpsOrdersConfig, life *proc.Scope) (pgapi.BuildAPI, error) {
		if c.Region != "eu" {
			t.Fatalf("Region = %q, want eu", c.Region)
		}
		if err := life.OnClose(func(context.Context) error { unwound = true; return nil }); err != nil {
			return nil, err
		}
		return nil, prepErr
	})
	if !errors.Is(err, prepErr) || !unwound {
		t.Fatalf("RunPublicHTTPSPrepared unwind: err=%v unwound=%t", err, unwound)
	}
}
