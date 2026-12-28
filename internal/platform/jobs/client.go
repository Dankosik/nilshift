package jobs

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/worker"
)

var (
	ErrConfig       = worker.ErrConfig
	ErrRegistry     = errors.New("job_registry_invalid")
	ErrUnknownKind  = errors.New("job_kind_unregistered")
	ErrDrainTimeout = worker.ErrDrainTimeout
	ErrAccess       = enqueue.ErrAccess
	ErrStartup      = errors.New("job_startup_failed")
)

const (
	DefaultJobTimeout                = 10 * time.Second
	retainIndefinitely time.Duration = -1
)

type accessError struct{ cause error }

func (accessError) Error() string     { return ErrAccess.Error() }
func (e accessError) Unwrap() []error { return []error{ErrAccess, e.cause} }

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	return CheckAccessFor(ctx, pool, "jobs_access", query, args...)
}

func mapAccessError(err error) error {
	if postgres.IsInsufficientPrivilege(err) {
		return accessError{err}
	}
	if errors.Is(err, postgres.ErrTarget) {
		return ErrAccess
	}
	return err
}

func CheckAccessFor(ctx context.Context, pool *pgxpool.Pool, phase, query string, args ...any) error {
	obs := postgres.Observer{Pool: pool, Message: "jobs_database"}
	return mapAccessError(obs.CheckAccess(ctx, phase, query, args...))
}

const workerAccessSQL = `has_table_privilege('app.river_job', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'UPDATE'))
			FROM unnest(ARRAY['state','attempt','attempted_at','attempted_by',
				'errors','finalized_at','metadata','scheduled_at']) AS col)
		AND has_table_privilege('app.river_queue', 'SELECT')
		AND has_table_privilege('app.river_queue', 'INSERT')
		AND has_table_privilege('app.river_queue', 'DELETE')
		AND has_column_privilege('app.river_queue', 'updated_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_leader', col, 'INSERT'))
			FROM unnest(ARRAY['leader_id','elected_at','expires_at']) AS col)
		AND has_column_privilege('app.river_leader', 'expires_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'DELETE')
		AND has_function_privilege('app.river_job_state_in_bitmask(bit, app.river_job_state)', 'EXECUTE')`

func CheckBaseWorkerAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return checkWorkerAccess(ctx, pool, false)
}

func checkWorkerAccess(ctx context.Context, pool *pgxpool.Pool, periodic bool) error {
	if err := CheckAccessFor(ctx, pool, "river_writable", "SELECT "+postgres.WritableSQL); err != nil {
		return err
	}
	return CheckAccessFor(ctx, pool, "river_access", "SELECT "+workerAccessSQL+
		" AND (NOT $1::boolean OR ("+enqueue.InsertAccess+"))", periodic)
}

func (r *Registry) access(ctx context.Context, pool *pgxpool.Pool) error {
	for _, check := range r.required {
		if err := check(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return mapAccessError(err)
		}
	}
	if err := checkWorkerAccess(ctx, pool, len(r.periodic) != 0); err != nil {
		if errors.Is(err, ErrAccess) {
			return err
		}
		return startupError(ctx, err)
	}
	return nil
}

func startupError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if postgres.IsInsufficientPrivilege(err) {
		return accessError{err}
	}
	return ErrStartup
}

func (r *Registry) checkJobBindings(ctx context.Context, pool *pgxpool.Pool) error {
	queues := make(map[string]string, len(r.kinds))
	for kind, b := range r.kinds {
		queues[kind] = b.queue
	}
	obs := postgres.Observer{Pool: pool, Message: "jobs_database"}
	start := time.Now()
	var incompatible bool
	err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE $1::jsonb->>kind IS DISTINCT FROM queue
	)`, queues).Scan(&incompatible)
	if err = obs.Observe(ctx, "river_kinds", start, err); err != nil {
		return startupError(ctx, err)
	}
	if incompatible {
		return ErrUnknownKind
	}
	return nil
}

func (r *Registry) newClient(pool *pgxpool.Pool, softStop time.Duration) (*river.Client[pgx.Tx], error) {
	for _, check := range r.checks {
		if check() != nil {
			return nil, ErrRegistry
		}
	}
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Schema:                      "app",
		Logger:                      slog.New(slog.DiscardHandler),
		MaxAttempts:                 enqueue.MaxAttempts,
		JobTimeout:                  DefaultJobTimeout,
		RescueStuckJobsAfter:        time.Minute,
		SoftStopTimeout:             softStop,
		CancelledJobRetentionPeriod: retainIndefinitely,
		DiscardedJobRetentionPeriod: retainIndefinitely,
		CompletedJobRetentionPeriod: retainIndefinitely,
		ReindexerIndexNames:         []string{},
		FetchOnlyKnownKinds:         true,
		Workers:                     r.workers,
		Queues:                      maps.Clone(r.queues),
		Plugins:                     []rivertype.Plugin{enqueue.TracePlugin(), attemptMiddleware()},
	})
	if err != nil {
		return nil, ErrRegistry
	}
	if _, err := client.PeriodicJobs().AddManySafely(r.periodic); err != nil {
		return nil, ErrRegistry
	}
	return client, nil
}
