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
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
)

func TestRunPreparedUnwindsPartialStartup(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := pgapi.Options{
		Role: pgapi.App, Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second,
		Postgres: fix.Config("orders", "orders_app"),
	}
	missing := opts
	missing.Role = ""
	err := pgapi.RunPrepared(t.Context(), missing, func(*proc.Scope) (pgapi.BuildServer, error) {
		t.Fatal("prepared dependencies without an explicit database role")
		return nil, nil
	})
	if !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("missing role = %v", err)
	}
	bad := opts
	bad.Postgres.PasswordFile = ""
	err = pgapi.RunPrepared(t.Context(), bad, func(*proc.Scope) (pgapi.BuildServer, error) {
		t.Fatal("prepared server before validating pool configuration")
		return nil, nil
	})
	if !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("startup = %v, want invalid pool configuration", err)
	}
	refused := errors.New("preparation refused")
	for _, test := range []struct {
		name       string
		prepareErr error
		build      bool
		want       error
	}{
		{name: "preparation refused", prepareErr: refused, want: refused},
		{name: "missing builder", want: configerr.ErrAssembly},
		{name: "build refused", build: true, want: web.ErrTrust},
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
					return nil, web.ErrTrust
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
		if err := life.OnClose(func(context.Context) error {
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
	if phase, cause := pgapi.Failure(err); phase != "startup" || cause != "startup_canceled" {
		t.Fatalf("canceled startup reported as %s %s", phase, cause)
	}
}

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
		err := pgapi.RunLocal(t.Context(), profile, invalid, func(context.Context, *http.ServeMux, *pgxpool.Pool, localSettings, *proc.Scope) (func(context.Context) error, error) {
			t.Fatal("mounted with invalid settings")
			return nil, nil
		})
		if !errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("invalid settings: %v", err)
		}
	}
	for _, tc := range []struct {
		check func(context.Context) error
		want  error
	}{
		{nil, proc.ErrRegistration},
		{func(context.Context) error { return denied }, denied},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		err := pgapi.RunLocal(ctx, profile, cfg, func(_ context.Context, _ *http.ServeMux, _ *pgxpool.Pool, got localSettings, _ *proc.Scope) (func(context.Context) error, error) {
			if got.Limit != cfg.Limit {
				t.Fatalf("mount received limit %d", got.Limit)
			}
			return tc.check, nil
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
