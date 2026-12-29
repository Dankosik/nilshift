package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/tlsroots"
)

type Config struct {
	Address                     string `json:"Address" yaml:"Address"`
	Database                    string `json:"Database" yaml:"Database"`
	User                        string `json:"User" yaml:"User"`
	PasswordFile                string `json:"PasswordFile" yaml:"PasswordFile"`
	CAFile                      string `json:"CAFile" yaml:"CAFile"`
	MaxConns                    int32  `json:"MaxConns" yaml:"MaxConns"`
	ConnectTimeoutMillis        int    `json:"ConnectTimeoutMillis,omitzero" yaml:"ConnectTimeoutMillis,omitempty"`
	LockTimeoutMillis           int    `json:"LockTimeoutMillis,omitzero" yaml:"LockTimeoutMillis,omitempty"`
	StatementTimeoutMillis      int    `json:"StatementTimeoutMillis,omitzero" yaml:"StatementTimeoutMillis,omitempty"`
	IdleInTxTimeoutMillis       int    `json:"IdleInTxTimeoutMillis,omitzero" yaml:"IdleInTxTimeoutMillis,omitempty"`
	WriteLockTimeoutMillis      int    `json:"WriteLockTimeoutMillis,omitzero" yaml:"WriteLockTimeoutMillis,omitempty"`
	WriteStatementTimeoutMillis int    `json:"WriteStatementTimeoutMillis,omitzero" yaml:"WriteStatementTimeoutMillis,omitempty"`
}

const (
	maxPostgresBackends          = 1<<18 - 1
	defaultConnectTimeoutMillis  = 500
	defaultLockTimeoutMillis     = 75
	defaultStatementTimeoutMs    = 250
	defaultIdleInTxTimeoutMillis = 2000
	defaultWriteLockTimeoutMs    = 650
	defaultWriteStatementMs      = 750
	defaultMigrationLockMs       = 25
	defaultMigrationStatementMs  = 5000
	maxConnectTimeoutMillis      = 60000
	maxLockTimeoutMillis         = 60000
	maxStatementTimeoutMillis    = 300000
	maxIdleInTxTimeoutMillis     = 300000
	writeOptionsKey              = "example.com/backend/internal/platform/postgres.writeOptions"
)

type poolTimeouts struct {
	lockMillis      int
	statementMillis int
	idleInTxMillis  int
	write           pgx.TxOptions
}

var (
	ErrConfig         = configerr.New("postgres")
	ErrTarget         = errors.New("postgres_target")
	ErrAcquireTimeout = errors.New("postgres acquire wait exceeded")
	errSessionTimeout = fmt.Errorf("postgres session check: %w", context.DeadlineExceeded)
	ownerName         = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")
)

func resolveMillis(val, def, maxVal int) (int, bool) {
	if val == 0 {
		return def, true
	}
	if val < 0 || val > maxVal {
		return 0, false
	}
	return val, true
}

func resolveTimeouts(cfg Config, lockDefault, statementDefault int) (poolTimeouts, error) {
	lock, ok := resolveMillis(cfg.LockTimeoutMillis, lockDefault, maxLockTimeoutMillis)
	if !ok {
		return poolTimeouts{}, ErrConfig.Field("LockTimeoutMillis", configerr.OutOfRange)
	}
	stmt, ok := resolveMillis(cfg.StatementTimeoutMillis, statementDefault, maxStatementTimeoutMillis)
	if !ok {
		return poolTimeouts{}, ErrConfig.Field("StatementTimeoutMillis", configerr.OutOfRange)
	}
	idle, ok := resolveMillis(cfg.IdleInTxTimeoutMillis, defaultIdleInTxTimeoutMillis, maxIdleInTxTimeoutMillis)
	if !ok {
		return poolTimeouts{}, ErrConfig.Field("IdleInTxTimeoutMillis", configerr.OutOfRange)
	}
	writeLock, ok := resolveMillis(cfg.WriteLockTimeoutMillis, defaultWriteLockTimeoutMs, maxLockTimeoutMillis)
	if !ok {
		return poolTimeouts{}, ErrConfig.Field("WriteLockTimeoutMillis", configerr.OutOfRange)
	}
	writeStmt, ok := resolveMillis(cfg.WriteStatementTimeoutMillis, defaultWriteStatementMs, maxStatementTimeoutMillis)
	if !ok {
		return poolTimeouts{}, ErrConfig.Field("WriteStatementTimeoutMillis", configerr.OutOfRange)
	}
	return poolTimeouts{
		lockMillis:      lock,
		statementMillis: stmt,
		idleInTxMillis:  idle,
		write:           writeOptions(writeLock, writeStmt),
	}, nil
}

func writeOptions(lockMillis, statementMillis int) pgx.TxOptions {
	return pgx.TxOptions{BeginQuery: fmt.Sprintf(
		"BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout='%s'; SET LOCAL statement_timeout='%s'",
		formatPGMillis(lockMillis), formatPGMillis(statementMillis))}
}

func formatPGMillis(ms int) string {
	if ms%1000 == 0 {
		return strconv.Itoa(ms/1000) + "s"
	}
	return strconv.Itoa(ms) + "ms"
}

type sessionProfile uint8

const (
	writePrimary sessionProfile = iota
	readPrimary
	migratePrimary
)

func NewPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(PreparePool(ctx, owner, cfg))
}

func PreparePool(ctx context.Context, owner string, cfg Config) (func() (*pgxpool.Pool, error), error) {
	return prepareRuntimePool(ctx, owner, owner+"_app", writePrimary, cfg)
}

func NewWebhookPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(PrepareWebhookPool(ctx, owner, cfg))
}

func PrepareWebhookPool(ctx context.Context, owner string, cfg Config) (func() (*pgxpool.Pool, error), error) {
	return prepareRuntimePool(ctx, owner, owner+"_webhook", writePrimary, cfg)
}

func NewPrimaryReadPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_app", readPrimary, cfg))
}

func NewWorkerPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_worker", writePrimary, cfg))
}

func ClosePool(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		pool.Close()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type poolAcquireError struct {
	err error
}

func (e poolAcquireError) Error() string { return e.err.Error() }
func (e poolAcquireError) Unwrap() error { return e.err }

func acquire(ctx context.Context, pool *pgxpool.Pool, maxWait time.Duration) (*pgxpool.Conn, error) {
	if pool == nil {
		return nil, ErrTarget
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wait, cancel := context.WithTimeoutCause(ctx, maxWait, ErrAcquireTimeout)
	defer cancel()
	if err := wait.Err(); err != nil {
		return nil, acquireError(ctx, wait)
	}
	conn, err := pool.Acquire(wait)
	if err != nil {
		if ctx.Err() != nil || wait.Err() != nil {
			return nil, acquireError(ctx, wait)
		}
		return nil, poolAcquireError{err: err}
	}
	if ctx.Err() != nil || wait.Err() != nil {
		conn.Release()
		return nil, acquireError(ctx, wait)
	}
	return conn, nil
}

func acquireError(ctx, wait context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if errors.Is(context.Cause(wait), ErrAcquireTimeout) {
		return ErrAcquireTimeout
	}
	return wait.Err()
}

func openPrepared(open func() (*pgxpool.Pool, error), err error) (*pgxpool.Pool, error) {
	if err != nil {
		return nil, err
	}
	return open()
}

func prepareRuntimePool(ctx context.Context, owner, login string, profile sessionProfile, cfg Config) (func() (*pgxpool.Pool, error), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	timeouts, err := resolveTimeouts(cfg, defaultLockTimeoutMillis, defaultStatementTimeoutMs)
	if err != nil {
		return nil, err
	}
	poolCfg, err := connectionConfig(ctx, owner, login, cfg)
	if err != nil {
		return nil, err
	}
	params := poolCfg.ConnConfig.RuntimeParams
	params["lock_timeout"] = formatPGMillis(timeouts.lockMillis)
	params["statement_timeout"] = formatPGMillis(timeouts.statementMillis)
	params["idle_in_transaction_session_timeout"] = formatPGMillis(timeouts.idleInTxMillis)
	check := checkTarget(owner, login, profile)
	poolCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		conn.PgConn().CustomData()[writeOptionsKey] = timeouts.write
		return check(ctx, conn)
	}
	return func() (*pgxpool.Pool, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return pgxpool.NewWithConfig(ctx, poolCfg)
	}, nil
}

func IsInsufficientPrivilege(err error) bool {
	pg, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pg != nil && pg.Code == pgerrcode.InsufficientPrivilege
}

func NewMigrationPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.MaxConns != 1 {
		return nil, fmt.Errorf("MaxConns must be 1 for migrations: %w", ErrConfig.Field("MaxConns", configerr.Conflict))
	}
	timeouts, err := resolveTimeouts(cfg, defaultMigrationLockMs, defaultMigrationStatementMs)
	if err != nil {
		return nil, err
	}
	pool, err := connectionConfig(ctx, owner, owner+"_migrator", cfg)
	if err != nil {
		return nil, err
	}
	pool.MaxConnLifetime = 0
	pool.MaxConnIdleTime = math.MaxInt64
	params := pool.ConnConfig.RuntimeParams
	params["lock_timeout"] = formatPGMillis(timeouts.lockMillis)
	params["statement_timeout"] = formatPGMillis(timeouts.statementMillis)
	if cfg.IdleInTxTimeoutMillis != 0 {
		params["idle_in_transaction_session_timeout"] = formatPGMillis(timeouts.idleInTxMillis)
	}
	var opened atomic.Bool
	pool.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		if opened.Load() {
			return ErrTarget
		}
		return nil
	}
	check := checkTarget(owner, owner+"_migrator", migratePrimary)
	pool.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if err := check(ctx, conn); err != nil {
			return err
		}
		opened.Store(true)
		return nil
	}
	return pgxpool.NewWithConfig(ctx, pool)
}

func ValidOwner(owner string) bool {
	return ownerName.MatchString(owner)
}

func connectionConfig(ctx context.Context, owner, user string, cfg Config) (*pgxpool.Config, error) {
	connectMs, ok := resolveMillis(cfg.ConnectTimeoutMillis, defaultConnectTimeoutMillis, maxConnectTimeoutMillis)
	if !ok {
		return nil, ErrConfig.Field("ConnectTimeoutMillis", configerr.OutOfRange)
	}
	switch {
	case !ValidOwner(owner):
		return nil, fmt.Errorf("invalid owner: %w", ErrConfig.Field("Owner", configerr.Invalid))
	case cfg.Database != owner:
		return nil, fmt.Errorf("expected Database to match owner: %w", ErrConfig.Field("Database", configerr.Conflict))
	case cfg.User != user:
		return nil, fmt.Errorf("expected User to match role: %w", ErrConfig.Field("User", configerr.Conflict))
	case cfg.MaxConns < 1 || cfg.MaxConns > maxPostgresBackends:
		return nil, fmt.Errorf("MaxConns out of range: %w", ErrConfig.Field("MaxConns", configerr.OutOfRange))
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		return nil, fmt.Errorf("context deadline required: %w", configerr.ErrAssembly)
	}
	host, port, err := endpoint.Target(cfg.Address)
	if err != nil {
		return nil, ErrConfig.Field("Address", configerr.Invalid)
	}
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "PG") {
			return nil, fmt.Errorf("unexpected PG environment variable: %w", ErrConfig.Field("Environment", configerr.Conflict))
		}
	}
	if cfg.CAFile == tlsroots.System {
		return nil, fmt.Errorf("CAFile must specify a file: %w", ErrConfig.Field("CAFile", configerr.Unsupported))
	}
	roots, err := tlsroots.LoadFile(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	params := url.Values{
		"sslmode":      {"verify-full"},
		"sslcertmode":  {"disable"},
		"sslrootcert":  {""},
		"passfile":     {""},
		"require_auth": {"scram-sha-256"},
	}
	dsn := url.URL{
		Scheme:   "postgres",
		Host:     cfg.Address,
		User:     url.User(user),
		Path:     "/" + owner,
		RawQuery: params.Encode(),
	}
	pool, err := pgxpool.ParseConfig(dsn.String())
	if err != nil {
		return nil, fmt.Errorf("parse connection settings: %w", ErrConfig.Field("Address", configerr.Invalid))
	}
	conn := pool.ConnConfig
	if conn.Host != host || conn.Port != port || conn.Database != owner || conn.User != user ||
		len(conn.Fallbacks) != 0 || conn.TLSConfig == nil || conn.TLSConfig.InsecureSkipVerify ||
		conn.TLSConfig.ServerName != conn.Host || conn.SSLCertMode != "disable" {
		return nil, fmt.Errorf("unexpected connection target or TLS settings: %w", ErrConfig.Field("Address", configerr.Conflict))
	}
	conn.TLSConfig.RootCAs = roots
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		return nil, ErrConfig.File("PasswordFile", err, secretfile.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn.Password = password
	conn.ConnectTimeout = time.Duration(connectMs) * time.Millisecond
	pool.MaxConns = cfg.MaxConns
	pool.MinConns = 0
	pool.MinIdleConns = 0
	return pool, nil
}

const RoleScopeSQL = `r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
	AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
	AND d.datdba <> r.oid AND NOT has_database_privilege(r.oid, d.oid, 'CREATE,TEMPORARY')
	AND (is_migrator OR NOT EXISTS (SELECT FROM pg_catalog.pg_shdepend dep
		WHERE dep.dbid = d.oid AND dep.refclassid = 'pg_catalog.pg_authid'::regclass
		AND dep.refobjid = r.oid AND dep.deptype = 'o'))
	AND NOT EXISTS (SELECT FROM pg_catalog.pg_namespace n
		WHERE n.nspowner = r.oid OR (n.nspname NOT IN ('app', 'migrations') AND has_schema_privilege(r.oid, n.oid, 'CREATE')))
	AND has_schema_privilege(r.oid, 'app', 'USAGE')
	AND has_schema_privilege(r.oid, 'app', 'CREATE') = is_migrator
	AND has_schema_privilege(r.oid, 'migrations', 'USAGE') = is_migrator
	AND has_schema_privilege(r.oid, 'migrations', 'CREATE') = is_migrator`

func checkTarget(database, user string, profile sessionProfile) func(context.Context, *pgx.Conn) error {
	return func(parent context.Context, conn *pgx.Conn) error {
		ctx, cancel := context.WithTimeoutCause(parent, 250*time.Millisecond, errSessionTimeout)
		defer cancel()
		var ok bool
		err := conn.QueryRow(ctx, `SELECT current_database()::text = $1
			AND session_user::text = $2 AND current_user::text = $2
			AND current_setting('search_path') = 'app, pg_temp'
			AND current_schemas(false) = ARRAY['app']::name[]
			AND `+PrimarySQL+` AND ($4 OR `+transactionWritableSQL+`)
			AND has_database_privilege(d.oid, 'CONNECT')
			AND `+RoleScopeSQL+`
			FROM pg_catalog.pg_roles r
			JOIN pg_catalog.pg_database d ON d.datname = current_database()
			CROSS JOIN (VALUES ($3::boolean)) AS profile(is_migrator)
			WHERE r.rolname = session_user`, database, user, profile == migratePrimary, profile == readPrimary).Scan(&ok)
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(context.Cause(ctx), errSessionTimeout) {
				return errSessionTimeout
			}
			return ctxErr
		}
		if err != nil {
			return err
		}
		if !ok {
			return ErrTarget
		}
		return nil
	}
}
