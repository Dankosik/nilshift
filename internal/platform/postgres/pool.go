// Package postgres provides fail-closed PostgreSQL pools, role verification,
// bounded transactions, access checks, and operation diagnostics.
package postgres

import (
	"cmp"
	"context"
	"crypto/x509"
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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/tlsroots"
)

// Config configures a fail-closed PostgreSQL connection pool for a single
// database owner and role. Connections require TLS verify-full with CAFile,
// SCRAM-SHA-256 authentication using PasswordFile, and no PG* environment
// variables. Zero timeout fields use safe defaults; negative values or values
// above platform caps fail validation.
type Config struct {
	// Address is the host:port target of the PostgreSQL primary.
	Address string `json:"Address" yaml:"Address"`
	// Database must match the owner passed to the pool constructor.
	Database string `json:"Database" yaml:"Database"`
	// User must match the role expected by the pool constructor (for example owner_app).
	User string `json:"User" yaml:"User"`
	// PasswordFile points to a secret file containing the role password.
	PasswordFile string `json:"PasswordFile" yaml:"PasswordFile"`
	// CAFile points to a PEM certificate bundle; tlsroots.System is rejected.
	CAFile string `json:"CAFile" yaml:"CAFile"`
	// MaxConns bounds the pool size; migrations require MaxConns == 1.
	MaxConns int32 `json:"MaxConns" yaml:"MaxConns"`
	// ConnectTimeoutMillis bounds TCP/TLS/auth connect time (default 500ms, max 60s).
	ConnectTimeoutMillis int `json:"ConnectTimeoutMillis,omitzero" yaml:"ConnectTimeoutMillis,omitempty"`
	// LockTimeoutMillis sets session lock_timeout (default 75ms, 25ms for migrations; max 60s).
	LockTimeoutMillis int `json:"LockTimeoutMillis,omitzero" yaml:"LockTimeoutMillis,omitempty"`
	// StatementTimeoutMillis sets session statement_timeout (default 250ms, 5s for migrations; max 300s).
	StatementTimeoutMillis int `json:"StatementTimeoutMillis,omitzero" yaml:"StatementTimeoutMillis,omitempty"`
	// IdleInTxTimeoutMillis sets idle_in_transaction_session_timeout (default 2s, max 300s; omitted on migrations when zero).
	IdleInTxTimeoutMillis int `json:"IdleInTxTimeoutMillis,omitzero" yaml:"IdleInTxTimeoutMillis,omitempty"`
	// WriteLockTimeoutMillis sets SET LOCAL lock_timeout for write transactions (default 650ms, max 60s).
	WriteLockTimeoutMillis int `json:"WriteLockTimeoutMillis,omitzero" yaml:"WriteLockTimeoutMillis,omitempty"`
	// WriteStatementTimeoutMillis sets SET LOCAL statement_timeout for write transactions (default 750ms, max 300s).
	WriteStatementTimeoutMillis int `json:"WriteStatementTimeoutMillis,omitzero" yaml:"WriteStatementTimeoutMillis,omitempty"`
}

const (
	maxPostgresBackends             = 1<<18 - 1
	defaultConnectTimeoutMillis     = 500
	defaultLockTimeoutMillis        = 75
	defaultStatementTimeoutMillis   = 250
	defaultIdleInTxTimeoutMillis    = 2000
	defaultWriteLockTimeoutMillis   = 650
	defaultWriteStatementMillis     = 750
	defaultMigrationLockMillis      = 25
	defaultMigrationStatementMillis = 5000
	maxConnectTimeoutMillis         = 60000
	maxLockTimeoutMillis            = 60000
	maxStatementTimeoutMillis       = 300000
	maxIdleInTxTimeoutMillis        = 300000
	sessionCheckTimeout             = 250 * time.Millisecond
	writeOptionsKey                 = "example.com/backend/internal/platform/postgres.writeOptions"

	sessionCheckSQL = `SELECT current_database()::text = $1
		AND session_user::text = $2 AND current_user::text = $2
		AND current_setting('search_path') = 'app, pg_temp'
		AND current_schemas(false) = ARRAY['app']::name[]
		AND ` + PrimarySQL + ` AND ($4 OR ` + transactionWritableSQL + `)
		AND has_database_privilege(d.oid, 'CONNECT')
		AND ` + tablecheck.RoleScopeSQL + `
	FROM pg_catalog.pg_roles r
	JOIN pg_catalog.pg_database d ON d.datname = current_database()
	CROSS JOIN (VALUES ($3::boolean)) AS profile(is_migrator)
	WHERE r.rolname = session_user`
)

var (
	// ErrConfig wraps invalid or conflicting PostgreSQL pool configuration errors.
	ErrConfig = configerr.New("postgres")
	// ErrTarget reports a wrong database, role, schema, writability state, nil pool, or failed access check.
	ErrTarget = errors.New("postgres_target")
	// ErrAcquireTimeout reports that acquiring a pool connection exceeded the caller's acquire limit while the parent context remained active.
	ErrAcquireTimeout = errors.New("postgres acquire wait exceeded")
	errSessionTimeout = fmt.Errorf("postgres session check: %w", context.DeadlineExceeded)
	ownerName         = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")

	defaultWriteOptions = writeOptions(defaultWriteLockTimeoutMillis, defaultWriteStatementMillis)
)

type poolTimeouts struct {
	lockMillis      int
	statementMillis int
	idleInTxMillis  int
	write           pgx.TxOptions
}

type poolTarget struct {
	host           string
	port           uint16
	connectTimeout time.Duration
}

type sessionProfile uint8

const (
	writePrimary sessionProfile = iota
	readPrimary
	migratePrimary
)

// NewPool opens a writable primary pool for the owner_app role. The context
// must carry a deadline. Each new connection verifies the database, role,
// search_path (app, pg_temp), primary writability, and least-privilege role scope.
func NewPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(PreparePool(ctx, owner, cfg))
}

// PreparePool validates cfg and returns a deferred opener for an owner_app
// writable primary pool without opening network connections yet. The context
// must carry a deadline and also governs the deferred open.
func PreparePool(ctx context.Context, owner string, cfg Config) (func() (*pgxpool.Pool, error), error) {
	return prepareRuntimePool(ctx, owner, owner+"_app", writePrimary, cfg)
}

// NewWebhookPool opens a writable primary pool for the owner_webhook role.
func NewWebhookPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(PrepareWebhookPool(ctx, owner, cfg))
}

// PrepareWebhookPool validates cfg and returns a deferred opener for an
// owner_webhook writable primary pool.
func PrepareWebhookPool(ctx context.Context, owner string, cfg Config) (func() (*pgxpool.Pool, error), error) {
	return prepareRuntimePool(ctx, owner, owner+"_webhook", writePrimary, cfg)
}

// NewPrimaryReadPool opens a primary pool for the owner_app role that allows
// read-only sessions without requiring transaction_read_only to be off.
func NewPrimaryReadPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_app", readPrimary, cfg))
}

// NewWorkerPool opens a writable primary pool for the owner_worker role.
func NewWorkerPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_worker", writePrimary, cfg))
}

// NewJobCleanupPool opens a writable primary pool for the owner_cleanup role.
func NewJobCleanupPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_cleanup", writePrimary, cfg))
}

// NewOperatorPool opens a writable primary pool for the owner_operator role.
func NewOperatorPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_operator", writePrimary, cfg))
}

// NewMigrationPool opens a single-connection writable primary pool for the
// owner_migrator role. cfg.MaxConns must be 1, and the pool rejects any
// reconnect after its initial verified session so session-scoped migration
// locks cannot silently drop and re-acquire on a fresh backend.
func NewMigrationPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.MaxConns != 1 {
		return nil, fmt.Errorf("MaxConns must be 1 for migrations: %w", ErrConfig.Field("MaxConns", configerr.Conflict))
	}
	timeouts, err := resolveTimeouts(cfg, defaultMigrationLockMillis, defaultMigrationStatementMillis)
	if err != nil {
		return nil, err
	}
	poolCfg, err := connectionConfig(ctx, owner, owner+"_migrator", cfg)
	if err != nil {
		return nil, err
	}
	poolCfg.MaxConnLifetime = 0
	poolCfg.MaxConnIdleTime = math.MaxInt64
	params := poolCfg.ConnConfig.RuntimeParams
	params["lock_timeout"] = formatPGMillis(timeouts.lockMillis)
	params["statement_timeout"] = formatPGMillis(timeouts.statementMillis)
	if cfg.IdleInTxTimeoutMillis != 0 {
		params["idle_in_transaction_session_timeout"] = formatPGMillis(timeouts.idleInTxMillis)
	}
	var opened atomic.Bool
	poolCfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		if opened.Load() {
			return ErrTarget
		}
		return nil
	}
	poolCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if err := checkTarget(ctx, conn, owner, owner+"_migrator", migratePrimary); err != nil {
			return err
		}
		opened.Store(true)
		return nil
	}
	return pgxpool.NewWithConfig(ctx, poolCfg)
}

// ClosePool closes pool and waits until closing finishes or ctx expires.
// Idle connections close immediately while borrowed connections remain usable
// until released. A nil pool is a no-op.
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

// ValidOwner reports whether owner is a valid lowercase database owner name
// (1-31 ASCII lowercase letters or digits starting with a letter).
func ValidOwner(owner string) bool {
	return ownerName.MatchString(owner)
}

// CheckAppSession verifies that an idle conn is connected to owner's writable
// primary as owner_app with search_path = app, pg_temp and least-privilege role scope.
func CheckAppSession(ctx context.Context, conn *pgx.Conn, owner string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if conn == nil || !ValidOwner(owner) || conn.PgConn().TxStatus() != 'I' {
		return ErrTarget
	}
	return checkTarget(ctx, conn, owner, owner+"_app", writePrimary)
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
	wait, cancel := context.WithTimeoutCause(ctx, maxWait, ErrAcquireTimeout)
	defer cancel()
	if err := acquireError(ctx, wait); err != nil {
		return nil, err
	}
	conn, err := pool.Acquire(wait)
	if waitErr := acquireError(ctx, wait); waitErr != nil {
		if conn != nil {
			conn.Release()
		}
		return nil, waitErr
	}
	if err != nil {
		return nil, poolAcquireError{err: err}
	}
	return conn, nil
}

func acquireError(ctx, wait context.Context) error {
	if wait.Err() != nil {
		return cmp.Or(ctx.Err(), ErrAcquireTimeout)
	}
	return ctx.Err()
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
	timeouts, err := resolveTimeouts(cfg, defaultLockTimeoutMillis, defaultStatementTimeoutMillis)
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
	poolCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		conn.PgConn().CustomData()[writeOptionsKey] = timeouts.write
		return checkTarget(ctx, conn, owner, login, profile)
	}
	return func() (*pgxpool.Pool, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return pgxpool.NewWithConfig(ctx, poolCfg)
	}, nil
}

func connectionConfig(ctx context.Context, owner, user string, cfg Config) (*pgxpool.Config, error) {
	target, err := validatePoolTarget(ctx, owner, user, cfg)
	if err != nil {
		return nil, err
	}
	if err := rejectPostgresEnv(); err != nil {
		return nil, err
	}
	roots, err := loadPoolTLS(cfg.CAFile)
	if err != nil {
		return nil, err
	}
	poolCfg, err := parsePoolConfig(cfg, target, roots)
	if err != nil {
		return nil, err
	}
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		return nil, ErrConfig.File("PasswordFile", err, secretfile.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	poolCfg.ConnConfig.Password = password
	poolCfg.ConnConfig.ConnectTimeout = target.connectTimeout
	poolCfg.MaxConns = cfg.MaxConns
	poolCfg.MinConns = 0
	poolCfg.MinIdleConns = 0
	return poolCfg, nil
}

func validatePoolTarget(ctx context.Context, owner, user string, cfg Config) (poolTarget, error) {
	connectMs, ok := resolveMillis(cfg.ConnectTimeoutMillis, defaultConnectTimeoutMillis, maxConnectTimeoutMillis)
	if !ok {
		return poolTarget{}, ErrConfig.Field("ConnectTimeoutMillis", configerr.OutOfRange)
	}
	switch {
	case !ValidOwner(owner):
		return poolTarget{}, fmt.Errorf("invalid owner: %w", ErrConfig.Field("Owner", configerr.Invalid))
	case cfg.Database != owner:
		return poolTarget{}, fmt.Errorf("expected Database to match owner: %w", ErrConfig.Field("Database", configerr.Conflict))
	case cfg.User != user:
		return poolTarget{}, fmt.Errorf("expected User to match role: %w", ErrConfig.Field("User", configerr.Conflict))
	case cfg.MaxConns < 1 || cfg.MaxConns > maxPostgresBackends:
		return poolTarget{}, fmt.Errorf("MaxConns out of range: %w", ErrConfig.Field("MaxConns", configerr.OutOfRange))
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		return poolTarget{}, fmt.Errorf("context deadline required: %w", configerr.ErrAssembly)
	}
	host, port, err := endpoint.Target(cfg.Address)
	if err != nil {
		return poolTarget{}, ErrConfig.Field("Address", configerr.Invalid)
	}
	return poolTarget{
		host:           host,
		port:           port,
		connectTimeout: time.Duration(connectMs) * time.Millisecond,
	}, nil
}

func rejectPostgresEnv() error {
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "PG") {
			return fmt.Errorf("unexpected PG environment variable: %w", ErrConfig.Field("Environment", configerr.Conflict))
		}
	}
	return nil
}

func loadPoolTLS(caFile string) (*x509.CertPool, error) {
	if caFile == tlsroots.System {
		return nil, fmt.Errorf("CAFile must specify a file: %w", ErrConfig.Field("CAFile", configerr.Unsupported))
	}
	roots, err := tlsroots.LoadFile(caFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	return roots, nil
}

func parsePoolConfig(cfg Config, target poolTarget, roots *x509.CertPool) (*pgxpool.Config, error) {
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
		User:     url.User(cfg.User),
		Path:     "/" + cfg.Database,
		RawQuery: params.Encode(),
	}
	poolCfg, err := pgxpool.ParseConfig(dsn.String())
	if err != nil {
		return nil, fmt.Errorf("parse connection settings: %w", ErrConfig.Field("Address", configerr.Invalid))
	}
	conn := poolCfg.ConnConfig
	if conn.Host != target.host || conn.Port != target.port || conn.Database != cfg.Database || conn.User != cfg.User ||
		len(conn.Fallbacks) != 0 || conn.TLSConfig == nil || conn.TLSConfig.InsecureSkipVerify ||
		conn.TLSConfig.ServerName != conn.Host || conn.SSLCertMode != "disable" {
		return nil, fmt.Errorf("unexpected connection target or TLS settings: %w", ErrConfig.Field("Address", configerr.Conflict))
	}
	conn.TLSConfig.RootCAs = roots
	return poolCfg, nil
}

func resolveMillis(val, def, maxVal int) (int, bool) {
	if val < 0 || val > maxVal {
		return 0, false
	}
	return cmp.Or(val, def), true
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
	writeLock, ok := resolveMillis(cfg.WriteLockTimeoutMillis, defaultWriteLockTimeoutMillis, maxLockTimeoutMillis)
	if !ok {
		return poolTimeouts{}, ErrConfig.Field("WriteLockTimeoutMillis", configerr.OutOfRange)
	}
	writeStmt, ok := resolveMillis(cfg.WriteStatementTimeoutMillis, defaultWriteStatementMillis, maxStatementTimeoutMillis)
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

func connectionWriteOptions(conn *pgxpool.Conn) pgx.TxOptions {
	if opts, ok := conn.Conn().PgConn().CustomData()[writeOptionsKey].(pgx.TxOptions); ok {
		return opts
	}
	return defaultWriteOptions
}

func formatPGMillis(ms int) string {
	if ms%1000 == 0 {
		return strconv.Itoa(ms/1000) + "s"
	}
	return strconv.Itoa(ms) + "ms"
}

func checkTarget(parent context.Context, conn *pgx.Conn, database, user string, profile sessionProfile) error {
	ctx, cancel := context.WithTimeoutCause(parent, sessionCheckTimeout, errSessionTimeout)
	defer cancel()
	var ok bool
	err := conn.QueryRow(ctx, sessionCheckSQL, database, user, profile == migratePrimary, profile == readPrimary).Scan(&ok)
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
