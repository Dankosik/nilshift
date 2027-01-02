// Package filecleanup runs periodic River jobs or bound batches that expire
// file reservations and delete due objects from S3 storage.
package filecleanup

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	cleanupConcurrency   = 1
	cleanupInterval      = time.Minute
	defaultJobBatchLimit = 64
	expireBatchLimit     = 100
)

// Config configures the file cleanup worker and S3 client. Its formatted and
// logged representations are redacted.
type Config struct {
	jobs.Config `yaml:",inline"`
	S3          s3store.Config `yaml:"S3"`
	// HistoryVerified must be true to confirm cleanup history invariants were checked before enabling the worker.
	HistoryVerified bool `yaml:"HistoryVerified"`
	// DeleteObjects enables S3 deletion and reservation expiry; when false, the worker runs read-only PreviewSQL only.
	DeleteObjects bool `yaml:"DeleteObjects"`
}

// String redacts Config when formatted.
func (Config) String() string { return "[redacted]" }

// GoString redacts Config in %#v formatting.
func (Config) GoString() string { return "filecleanup.Config{[redacted]}" }

// LogValue redacts Config in structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Policy supplies product-specific access checks, reservation expiry, and
// dry-run preview queries for file cleanup.
type Policy struct {
	// CheckAccess verifies product table privileges during registration and Bind.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// ExpireTx expires up to limit overdue reservations inside tx and reports backlog metrics.
	ExpireTx func(context.Context, pgx.Tx, int) (Expiry, error)
	// PreviewSQL counts cleanup candidates inside a read-only transaction when DeleteObjects is false.
	PreviewSQL string
}

// Worker coordinates reservation expiration and S3 object deletion against
// app.file_cleanup. Worker is safe for concurrent use after Open; a nil or
// zero Worker fails closed with jobs.ErrRegistry. Its formatted and logged
// representations are redacted.
type Worker struct {
	store  *s3store.Store
	policy Policy
}

// String redacts Worker when formatted.
func (Worker) String() string { return "[redacted]" }

// GoString redacts Worker in %#v formatting.
func (Worker) GoString() string { return "filecleanup.Worker{[redacted]}" }

// LogValue redacts Worker in structured logs.
func (*Worker) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Batch runs one bounded cleanup pass deleting at most limit due objects under
// jobs.DefaultJobTimeout.
type Batch func(ctx context.Context, limit int) (Report, error)

// Expiry summarizes reservations expired in one cleanup pass and the age in
// seconds of the oldest still-due entry.
type Expiry struct {
	Expired          int64
	OldestDueSeconds float64
}

// Report summarizes reservation expiries, claimed candidates, and confirmed S3
// deletions from one cleanup pass.
type Report struct {
	Expiry
	Candidates, Deleted int
}

type failure string

func (e failure) Error() string     { return string(e) }
func (e failure) JobReason() string { return string(e) }

const (
	errDatabase failure = "attachment_database_failure"
	errTimeout  failure = "attachment_cleanup_timeout"
	// ErrDeleteDenied indicates S3 rejected object deletion with permission denied.
	ErrDeleteDenied failure = "attachment_delete_denied"
	// ErrDeleteUnknown indicates S3 object deletion ended with an unconfirmed or unexpected error.
	ErrDeleteUnknown failure = "attachment_delete_unknown"
)

// Open validates c and policy, constructs an S3 store when DeleteObjects is
// enabled (registering idle-connection cleanup on scope), and returns a Worker.
// When DeleteObjects is true, S3.RequestTimeoutMillis must be strictly less
// than jobs.DefaultJobTimeout.
func Open(scope *proc.Scope, c Config, policy Policy) (*Worker, error) {
	if !c.HistoryVerified {
		return nil, jobs.ErrConfig.Field("HistoryVerified", configerr.Required)
	}
	if !validPolicy(policy, c.DeleteObjects) {
		return nil, jobs.ErrRegistry
	}
	if !c.DeleteObjects {
		return &Worker{policy: policy}, nil
	}
	if c.S3.RequestTimeoutMillis >= jobs.DefaultJobTimeout.Milliseconds() {
		return nil, jobs.ErrConfig.Field("S3.RequestTimeoutMillis", configerr.Conflict)
	}
	store, err := s3store.New(c.S3)
	if err != nil {
		return nil, errors.Join(jobs.ErrConfig, err)
	}
	if err := scope.OwnClose(store.CloseIdleConnections); err != nil {
		return nil, err
	}
	return &Worker{store: store, policy: policy}, nil
}

func validPolicy(policy Policy, deleteObjects bool) bool {
	if policy.CheckAccess == nil || strings.TrimSpace(policy.PreviewSQL) == "" {
		return false
	}
	return !deleteObjects || policy.ExpireTx != nil
}

func (w *Worker) configured() bool {
	return w != nil && validPolicy(w.policy, w.store != nil)
}

func (w *Worker) bind(pool *pgxpool.Pool) *boundWorker {
	return &boundWorker{
		pool:   pool,
		store:  w.store,
		policy: w.policy,
	}
}

// Register adds least-privilege access checks on app.file_cleanup, registers a
// single-concurrency cleanup worker for job type T on queue, and schedules it
// every minute.
func Register[T river.JobArgs](registry *jobs.Registry, queue string, pool *pgxpool.Pool, worker *Worker) error {
	if registry == nil || pool == nil || !worker.configured() || queue == "" {
		return jobs.ErrRegistry
	}
	bound := worker.bind(pool)
	registry.Require(bound.checkAccess)
	jobs.Register(registry, queue, cleanupConcurrency, river.WorkFunc(bound.runJob[T]))
	jobs.RegisterPeriodic[T](registry, queue, cleanupInterval)
	return nil
}

// Bind verifies database privileges on pool and returns a Batch runner for
// direct invocation outside River.
func (w *Worker) Bind(ctx context.Context, pool *pgxpool.Pool) (Batch, error) {
	if !w.configured() || pool == nil {
		return nil, jobs.ErrRegistry
	}
	bound := w.bind(pool)
	if err := bound.checkAccess(ctx); err != nil {
		return nil, err
	}
	return bound.runBatch, nil
}

func (w *boundWorker) checkAccess(ctx context.Context) error {
	if err := w.policy.CheckAccess(ctx, w.pool); err != nil {
		return err
	}
	return jobs.CheckAccess(ctx, w.pool, fileCleanupAccessSQL)
}

const fileCleanupAccessSQL = `SELECT coalesce((
	SELECT has_table_privilege(c.oid, 'SELECT')
		AND has_column_privilege(c.oid, 'next_cleanup_at', 'UPDATE')
		AND NOT has_column_privilege(c.oid, 'object_key', 'UPDATE')
		AND NOT has_table_privilege(c.oid, 'DELETE,INSERT')
	FROM pg_catalog.pg_class c
	WHERE c.oid = to_regclass('app.file_cleanup')
), false)`
