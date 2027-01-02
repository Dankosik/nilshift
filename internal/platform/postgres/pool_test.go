package postgres_test

import (
	"context"
	"crypto/x509"
	"errors"
	"maps"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service/configerr"
)

const filePassword = " pgxTestCanary+%?&user=other@host "

func testFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testConfig(t *testing.T) (context.Context, postgres.Config, *x509.Certificate) {
	t.Helper()
	postgrestest.UnsetEnv(t)
	caFile, ca := postgrestest.WriteLoopbackCA(t, t.TempDir(), "CA +&sslmode=disable.pem", "postgres.test")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx, postgres.Config{
		Address: "127.0.0.1:55432", Database: "ledger2", User: "ledger2_app", MaxConns: 1,
		CAFile:       caFile,
		PasswordFile: testFile(t, "password", filePassword+"\r\n"),
	}, ca
}

type cancelOnAcquireEnd struct {
	cancel context.CancelFunc
}

func (cancelOnAcquireEnd) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (cancelOnAcquireEnd) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (cancelOnAcquireEnd) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return ctx
}

func (c cancelOnAcquireEnd) TraceAcquireEnd(context.Context, *pgxpool.Pool, pgxpool.TraceAcquireEndData) {
	c.cancel()
}

func TestAcquireSkipsPoolWithoutBudget(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	db, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if conn, err := (postgres.Observer{}).Acquire(ctx, time.Second, 0); conn != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("nil pool got connection=%t, err=%v", conn != nil, err)
	}
	obs := postgres.Observer{Pool: db}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if conn, err := obs.Acquire(canceled, time.Second, 0); conn != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller got connection=%t, err=%v", conn != nil, err)
	}
	expired, stopExpired := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer stopExpired()
	if conn, err := obs.Acquire(expired, time.Second, 0); conn != nil || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, postgres.ErrAcquireTimeout) {
		t.Fatalf("expired parent got connection=%t, err=%v", conn != nil, err)
	}
	if conn, err := obs.Acquire(ctx, 0, 0); conn != nil || !errors.Is(err, postgres.ErrAcquireTimeout) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("expired wait got connection=%t, err=%v, parent=%v", conn != nil, err, ctx.Err())
	}
	if conn, err := obs.Acquire(ctx, -time.Millisecond, 0); conn != nil || !errors.Is(err, postgres.ErrAcquireTimeout) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("negative wait got connection=%t, err=%v", conn != nil, err)
	}
	if stats := db.Stat(); stats.CanceledAcquireCount() != 0 || stats.TotalConns() != 0 {
		t.Fatal("attempted pool acquisition without a budget")
	}

	targetCfg := db.Config()
	targetCfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return postgres.ErrTarget }
	targetPool, err := pgxpool.NewWithConfig(ctx, targetCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer targetPool.Close()
	if conn, err := (postgres.Observer{Pool: targetPool}).Acquire(ctx, time.Second, 0); conn != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("target failure acquire got connection=%t, err=%v", conn != nil, err)
	} else if kind, cause := postgres.Classify(ctx, err); kind != postgres.Unavailable || cause != "target" {
		t.Fatalf("target failure acquire classified as (%v, %q), want (Unavailable, target)", kind, cause)
	}

	raceParent, cancelRace := context.WithCancel(ctx)
	defer cancelRace()
	unblockConnect := make(chan struct{})
	raceCfg := db.Config()
	raceCfg.ConnConfig.Tracer = cancelOnAcquireEnd{cancel: cancelRace}
	raceCfg.BeforeConnect = func(connectCtx context.Context, _ *pgx.ConnConfig) error {
		select {
		case <-unblockConnect:
		case <-connectCtx.Done():
		}
		return errors.New("connect interrupted")
	}
	racePool, err := pgxpool.NewWithConfig(ctx, raceCfg)
	if err != nil {
		close(unblockConnect)
		t.Fatal(err)
	}
	defer racePool.Close()
	defer close(unblockConnect)
	if conn, err := (postgres.Observer{Pool: racePool}).Acquire(raceParent, 50*time.Millisecond, 0); conn != nil || !errors.Is(err, context.Canceled) || errors.Is(err, postgres.ErrAcquireTimeout) {
		t.Fatalf("parent cancel racing wait expiry got connection=%t, err=%v, want context.Canceled", conn != nil, err)
	}

	db.Close()
	if conn, err := obs.Acquire(ctx, time.Second, 0); conn != nil || err == nil {
		t.Fatalf("closed pool acquire got connection=%t, err=%v", conn != nil, err)
	} else if kind, cause := postgres.Classify(ctx, err); kind != postgres.Unavailable || cause != "failed" {
		t.Fatalf("closed pool acquire classified as (%v, %q), want (Unavailable, failed)", kind, cause)
	}
}

func TestNewPoolUsesOnlyTheConfiguredApplicationSession(t *testing.T) {
	ctx, base, ca := testConfig(t)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	for _, host := range []string{"127.0.0.1", "::1", "postgres.test"} {
		t.Run(host, func(t *testing.T) {
			cfg := base
			cfg.MaxConns = 3
			cfg.Address = net.JoinHostPort(host, "55432")
			pool, err := postgres.NewPool(ctx, "ledger2", cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			p := pool.Config()
			if p.MaxConns != 3 || p.MinConns != 0 || p.MinIdleConns != 0 || pool.Stat().TotalConns() != 0 {
				t.Fatal("expected a lazy pool with a three-connection limit")
			}
			conn := p.ConnConfig
			if conn.Host != host || conn.Port != 55432 || conn.Database != cfg.Database || conn.User != cfg.User || len(conn.Fallbacks) != 0 {
				t.Fatal("unexpected application target or fallback")
			}
			if conn.Password != filePassword || strings.Contains(p.ConnString(), "pgxTestCanary") {
				t.Fatal("expected the literal file password kept out of the DSN")
			}
			if conn.RequireAuth != "scram-sha-256" || conn.SSLCertMode != "disable" {
				t.Fatal("expected SCRAM without client certificates")
			}
			secure := conn.TLSConfig
			if secure == nil || secure.InsecureSkipVerify || secure.ServerName != host || !roots.Equal(secure.RootCAs) {
				t.Fatal("expected TLS with certificate and host verification")
			}
			want := map[string]string{
				"lock_timeout":                        "75ms",
				"statement_timeout":                   "250ms",
				"idle_in_transaction_session_timeout": "2s",
			}
			if conn.ConnectTimeout != 500*time.Millisecond || !maps.Equal(conn.RuntimeParams, want) {
				t.Fatalf("connect timeout %v, session settings %v", conn.ConnectTimeout, conn.RuntimeParams)
			}
		})
	}
}

func TestNewMigrationPoolRequiresOneMigratorSession(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	cfg.User = "ledger2_migrator"
	cfg.MaxConns = 2
	requireMigrationRefusal(t, ctx, "ledger2", cfg, postgres.ErrConfig)
	cfg.MaxConns = 1
	db, err := postgres.NewMigrationPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if stats := db.Stat(); stats.MaxConns() != 1 || stats.TotalConns() != 0 {
		t.Fatalf("expected a lazy single-session migration handle, got %+v", stats)
	}
	poolCfg := db.Config()
	if poolCfg.MaxConnLifetime != 0 || poolCfg.MaxConnIdleTime != math.MaxInt64 {
		t.Fatalf("single session subject to rotation: lifetime=%v idle=%v", poolCfg.MaxConnLifetime, poolCfg.MaxConnIdleTime)
	}
	params := poolCfg.ConnConfig.RuntimeParams
	if _, set := params["idle_in_transaction_session_timeout"]; set {
		t.Fatal("migration pool overrode the server idle transaction limit without an explicit setting")
	}
	if params["lock_timeout"] != "25ms" || params["statement_timeout"] != "5s" {
		t.Fatalf("migration lock timeout %q, statement timeout %q", params["lock_timeout"], params["statement_timeout"])
	}
}

func requirePoolRefusal(t *testing.T, ctx context.Context, owner string, cfg postgres.Config, want error) {
	t.Helper()
	for _, open := range []func(context.Context, string, postgres.Config) (*pgxpool.Pool, error){
		postgres.NewPool, postgres.NewPrimaryReadPool,
	} {
		pool, err := open(ctx, owner, cfg)
		if pool != nil {
			pool.Close()
		}
		if pool != nil || !errors.Is(err, want) {
			t.Errorf("application pool returned handle=%t, error=%v, want nil and %v", pool != nil, err, want)
		}
	}
}

func requireMigrationRefusal(t *testing.T, ctx context.Context, owner string, cfg postgres.Config, want error) {
	t.Helper()
	db, err := postgres.NewMigrationPool(ctx, owner, cfg)
	if db != nil {
		db.Close()
	}
	if db != nil || !errors.Is(err, want) {
		t.Errorf("NewMigrationPool returned handle=%t, error=%v, want nil and %v", db != nil, err, want)
	}
}

func requireRefusal(t *testing.T, ctx context.Context, owner string, cfg postgres.Config, want error) {
	t.Helper()
	cfg.User = owner + "_app"
	requirePoolRefusal(t, ctx, owner, cfg, want)
	cfg.User = owner + "_worker"
	if pool, err := postgres.NewWorkerPool(ctx, owner, cfg); pool != nil || !errors.Is(err, want) {
		if pool != nil {
			pool.Close()
		}
		t.Errorf("NewWorkerPool returned handle=%t, error=%v, want nil and %v", pool != nil, err, want)
	}
	cfg.User = owner + "_webhook"
	if pool, err := postgres.NewWebhookPool(ctx, owner, cfg); pool != nil || !errors.Is(err, want) {
		if pool != nil {
			pool.Close()
		}
		t.Errorf("NewWebhookPool returned handle=%t, error=%v, want nil and %v", pool != nil, err, want)
	}
	cfg.User = owner + "_migrator"
	requireMigrationRefusal(t, ctx, owner, cfg, want)
}

func TestConstructorsRequireTheSelectedOwnerAndRole(t *testing.T) {
	ctx, base, _ := testConfig(t)
	roles := []struct {
		wantUser string
		open     func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	}{
		{"ledger2_app", postgres.NewPool},
		{"ledger2_app", postgres.NewPrimaryReadPool},
		{"ledger2_worker", postgres.NewWorkerPool},
		{"ledger2_webhook", postgres.NewWebhookPool},
		{"ledger2_cleanup", postgres.NewJobCleanupPool},
		{"ledger2_operator", postgres.NewOperatorPool},
		{"ledger2_reader", postgres.NewReaderPool},
		{"ledger2_migrator", postgres.NewMigrationPool},
	}
	for _, user := range []string{
		"", "postgres", "other_app",
		"ledger2_app", "ledger2_worker", "ledger2_webhook",
		"ledger2_cleanup", "ledger2_operator", "ledger2_reader", "ledger2_migrator",
	} {
		for _, r := range roles {
			cfg := base
			cfg.User = user
			pool, err := r.open(ctx, "ledger2", cfg)
			if user == r.wantUser {
				if err != nil || pool == nil || pool.Config().ConnConfig.User != user {
					t.Errorf("%s rejected valid user %q: %v", r.wantUser, user, err)
				}
			} else if pool != nil || !errors.Is(err, postgres.ErrConfig) {
				t.Errorf("%s accepted invalid user %q: err=%v", r.wantUser, user, err)
			}
			if pool != nil {
				pool.Close()
			}
		}
	}
}

func TestConstructorsRequireLiveBoundedContext(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	requireRefusal(t, context.WithoutCancel(ctx), cfg.Database, cfg, configerr.ErrAssembly)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	requireRefusal(t, canceled, cfg.Database, cfg, context.Canceled)
	badCfg := cfg
	badCfg.LockTimeoutMillis = -1
	badCfg.MaxConns = 2
	requireRefusal(t, canceled, cfg.Database, badCfg, context.Canceled)
	expired, expire := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer expire()
	requireRefusal(t, expired, cfg.Database, cfg, context.DeadlineExceeded)
}

func TestPrepareConstructorsHonorDeferredCancellation(t *testing.T) {
	ctx, base, _ := testConfig(t)
	for _, tc := range []struct {
		name    string
		user    string
		prepare func(context.Context, string, postgres.Config) (func() (*pgxpool.Pool, error), error)
	}{
		{"app", "ledger2_app", postgres.PreparePool},
		{"webhook", "ledger2_webhook", postgres.PrepareWebhookPool},
		{"reader", "ledger2_reader", postgres.PrepareReaderPool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			cfg.User = tc.user
			call, cancel := context.WithCancel(ctx)
			open, err := tc.prepare(call, "ledger2", cfg)
			if err != nil {
				cancel()
				t.Fatalf("prepare %s: %v", tc.name, err)
			}
			cancel()
			pool, err := open()
			if pool != nil {
				pool.Close()
			}
			if pool != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("deferred open %s after cancel = (%v, %v), want nil and context.Canceled", tc.name, pool, err)
			}
		})
	}
}

func TestCheckAppSessionRequiresConnection(t *testing.T) {
	if err := postgres.CheckAppSession(t.Context(), nil, "ledger"); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("missing connection = %v, want ErrTarget", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := postgres.CheckAppSession(ctx, nil, "ledger"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled check = %v, want context.Canceled", err)
	}
}

func TestConstructorsRejectInvalidTargets(t *testing.T) {
	ctx, base, _ := testConfig(t)
	requirePoolRefusal(t, ctx, "other", base, postgres.ErrConfig)
	for _, owner := range []string{"", "1owner", "Upper", "../other", "owner?user=other", strings.Repeat("x", 32)} {
		cfg := base
		cfg.Database = owner
		cfg.User = owner + "_app"
		requirePoolRefusal(t, ctx, owner, cfg, postgres.ErrConfig)
	}
	for _, addr := range []string{"", "db.test,other.test:5432", "db.test:5432?sslmode=disable"} {
		cfg := base
		cfg.Address = addr
		requirePoolRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
	}
	for _, limit := range []int32{-1, 0, 1 << 18} {
		cfg := base
		cfg.MaxConns = limit
		requirePoolRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
	}
}

func TestConfigErrorsIdentifyFieldsWithoutValues(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	for _, field := range []string{"Address", "CAFile", "PasswordFile"} {
		bad := cfg
		switch field {
		case "Address":
			bad.Address = "private-host:invalid"
		case "CAFile":
			bad.CAFile = filepath.Join(t.TempDir(), "private-ca")
		case "PasswordFile":
			bad.PasswordFile = filepath.Join(t.TempDir(), "private-password")
		}
		pool, err := postgres.NewPool(ctx, "ledger2", bad)
		if pool != nil {
			pool.Close()
		}
		reason := "unreadable"
		if field == "Address" {
			reason = "invalid"
		}
		if pool != nil || !errors.Is(err, postgres.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) ||
			err.Error() != "configuration_invalid component=postgres field="+field+" reason="+reason {
			t.Errorf("%s returned pool=%t err=%v, want only field and ErrConfig", field, pool != nil, err)
		}
	}
}

func TestConstructorsRejectInvalidFiles(t *testing.T) {
	ctx, base, _ := testConfig(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.Symlink(base.CAFile, "system"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", filepath.Join(dir, "missing"), dir, "system", testFile(t, "ca.pem", "invalid certificate")} {
		cfg := base
		cfg.CAFile = path
		requirePoolRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
	}
	for _, path := range []string{"", filepath.Join(dir, "missing"), testFile(t, "empty", "")} {
		cfg := base
		cfg.PasswordFile = path
		requirePoolRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
	}
}

func TestConstructorsRejectAmbientPostgresSettings(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	for key, value := range map[string]string{
		"PGUSER":     "ledger2_migrator",
		"PGSSLMODE":  "disable",
		"PGPASSWORD": "",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			requireRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
		})
	}
}

func TestNewPoolIgnoresAmbientHomeRootCert(t *testing.T) {
	ctx, cfg, ca := testConfig(t)
	roots := x509.NewCertPool()
	roots.AddCert(ca)

	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{"invalid_pem", false},
		{"valid_pem", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			pgDir := filepath.Join(home, ".postgresql")
			if err := os.MkdirAll(pgDir, 0o700); err != nil {
				t.Fatal(err)
			}
			var ambientCA *x509.Certificate
			if tc.valid {
				_, ambientCA = postgrestest.WriteLoopbackCA(t, pgDir, "root.crt", "ambient.test")
			} else if err := os.WriteFile(filepath.Join(pgDir, "root.crt"), []byte("invalid certificate"), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("HOME", home)

			pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
			if err != nil {
				t.Fatalf("NewPool failed with ambient root.crt: %v", err)
			}
			defer pool.Close()
			secure := pool.Config().ConnConfig.TLSConfig
			if secure == nil || secure.ClientCAs != nil || !roots.Equal(secure.RootCAs) {
				t.Fatal("ambient $HOME/.postgresql/root.crt affected TLSConfig")
			}
			if ambientCA != nil {
				if _, err := ambientCA.Verify(x509.VerifyOptions{Roots: secure.RootCAs, DNSName: "ambient.test"}); err == nil {
					t.Fatal("ambient $HOME/.postgresql/root.crt was trusted")
				}
			}
		})
	}
}

func TestClosePool(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	if err := postgres.ClosePool(ctx, nil); err != nil {
		t.Fatalf("ClosePool(nil) = %v, want nil", err)
	}
	pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.ClosePool(ctx, pool); err != nil {
		t.Fatalf("ClosePool(pool) = %v, want nil", err)
	}
	if !postgrestest.IsClosedPool(ctx, pool) {
		t.Fatal("ClosePool returned nil without closing pool")
	}
}

func TestConfigCustomAndInvalidTimeouts(t *testing.T) {
	ctx, base, _ := testConfig(t)

	custom := base
	custom.ConnectTimeoutMillis = 1200
	custom.LockTimeoutMillis = 150
	custom.StatementTimeoutMillis = 1500
	custom.IdleInTxTimeoutMillis = 5000
	custom.WriteLockTimeoutMillis = 900
	custom.WriteStatementTimeoutMillis = 2000
	pool, err := postgres.NewPool(ctx, "ledger2", custom)
	if err != nil {
		t.Fatalf("NewPool with custom timeouts: %v", err)
	}
	defer pool.Close()
	connCfg := pool.Config().ConnConfig
	wantParams := map[string]string{
		"lock_timeout":                        "150ms",
		"statement_timeout":                   "1500ms",
		"idle_in_transaction_session_timeout": "5s",
	}
	if connCfg.ConnectTimeout != 1200*time.Millisecond || !maps.Equal(connCfg.RuntimeParams, wantParams) {
		t.Fatalf("connect=%v params=%v, want 1.2s and %v", connCfg.ConnectTimeout, connCfg.RuntimeParams, wantParams)
	}

	migCfg := custom
	migCfg.User = "ledger2_migrator"
	migPool, err := postgres.NewMigrationPool(ctx, "ledger2", migCfg)
	if err != nil {
		t.Fatalf("NewMigrationPool with custom timeouts: %v", err)
	}
	defer migPool.Close()
	migParams := migPool.Config().ConnConfig.RuntimeParams
	if !maps.Equal(migParams, wantParams) {
		t.Fatalf("migration params=%v, want %v", migParams, wantParams)
	}

	maxCaps := base
	maxCaps.ConnectTimeoutMillis = 60000
	maxCaps.LockTimeoutMillis = 60000
	maxCaps.StatementTimeoutMillis = 300000
	maxCaps.IdleInTxTimeoutMillis = 300000
	maxCaps.WriteLockTimeoutMillis = 60000
	maxCaps.WriteStatementTimeoutMillis = 300000
	maxPool, err := postgres.NewPool(ctx, "ledger2", maxCaps)
	if err != nil {
		t.Fatalf("NewPool at exact timeout caps: %v", err)
	}
	maxPool.Close()

	for _, tc := range []struct {
		name  string
		field string
		apply func(*postgres.Config)
	}{
		{"negative_connect", "ConnectTimeoutMillis", func(c *postgres.Config) { c.ConnectTimeoutMillis = -1 }},
		{"excessive_connect", "ConnectTimeoutMillis", func(c *postgres.Config) { c.ConnectTimeoutMillis = 60001 }},
		{"negative_lock", "LockTimeoutMillis", func(c *postgres.Config) { c.LockTimeoutMillis = -1 }},
		{"excessive_lock", "LockTimeoutMillis", func(c *postgres.Config) { c.LockTimeoutMillis = 60001 }},
		{"negative_statement", "StatementTimeoutMillis", func(c *postgres.Config) { c.StatementTimeoutMillis = -1 }},
		{"excessive_statement", "StatementTimeoutMillis", func(c *postgres.Config) { c.StatementTimeoutMillis = 300001 }},
		{"negative_idle", "IdleInTxTimeoutMillis", func(c *postgres.Config) { c.IdleInTxTimeoutMillis = -1 }},
		{"excessive_idle", "IdleInTxTimeoutMillis", func(c *postgres.Config) { c.IdleInTxTimeoutMillis = 300001 }},
		{"negative_write_lock", "WriteLockTimeoutMillis", func(c *postgres.Config) { c.WriteLockTimeoutMillis = -1 }},
		{"excessive_write_lock", "WriteLockTimeoutMillis", func(c *postgres.Config) { c.WriteLockTimeoutMillis = 60001 }},
		{"negative_write_statement", "WriteStatementTimeoutMillis", func(c *postgres.Config) { c.WriteStatementTimeoutMillis = -1 }},
		{"excessive_write_statement", "WriteStatementTimeoutMillis", func(c *postgres.Config) { c.WriteStatementTimeoutMillis = 300001 }},
		{"multiple_invalid", "LockTimeoutMillis", func(c *postgres.Config) {
			c.LockTimeoutMillis = -1
			c.StatementTimeoutMillis = -1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.apply(&cfg)
			pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
			if pool != nil {
				pool.Close()
			}
			want := "configuration_invalid component=postgres field=" + tc.field + " reason=out_of_range"
			if pool != nil || !errors.Is(err, postgres.ErrConfig) || err.Error() != want {
				t.Errorf("NewPool returned handle=%t, err=%v, want nil and %q", pool != nil, err, want)
			}
		})
	}
	badTimeout := base
	badTimeout.LockTimeoutMillis = -1
	requireRefusal(t, ctx, badTimeout.Database, badTimeout, postgres.ErrConfig)
}
