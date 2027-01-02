package jobs

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/jobs/privileges"
	"example.com/backend/internal/platform/postgres"
)

type databaseError struct{ category, cause error }

func (e databaseError) Error() string    { return e.category.Error() }
func (e databaseError) GoString() string { return e.Error() }
func (e databaseError) Unwrap() []error  { return []error{e.category, e.cause} }

func dbObserver(pool *pgxpool.Pool) postgres.Observer {
	return postgres.Observer{Pool: pool, Message: "jobs_database"}
}

// CheckAccess evaluates a boolean SQL privilege check against pool under phase
// "jobs_access", wrapping access-denied errors with [ErrAccess].
func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	return CheckAccessFor(ctx, pool, "jobs_access", query, args...)
}

// CheckAccessFor evaluates a boolean SQL privilege check against pool under
// phase, wrapping access-denied errors with [ErrAccess].
func CheckAccessFor(ctx context.Context, pool *pgxpool.Pool, phase, query string, args ...any) error {
	err := dbObserver(pool).CheckAccess(ctx, phase, query, args...)
	if postgres.IsAccessDenied(err) {
		return databaseError{ErrAccess, err}
	}
	return err
}

// RequiredAccessError wraps PostgreSQL required-access failures with
// [ErrAccess] when not already wrapped.
func RequiredAccessError(err error) error {
	if !errors.Is(err, ErrAccess) && postgres.IsRequiredAccessFailure(err) {
		return databaseError{ErrAccess, err}
	}
	return err
}

const workerAccessSQL = `has_table_privilege('app.river_job', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'UPDATE'))
			FROM unnest(ARRAY[` + privileges.JobWorkerUpdateColumns + `]) AS col)
		AND has_table_privilege('app.river_queue', 'SELECT')
		AND has_table_privilege('app.river_queue', 'INSERT')
		AND has_table_privilege('app.river_queue', 'DELETE')
		AND has_column_privilege('app.river_queue', 'updated_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_leader', col, 'INSERT'))
			FROM unnest(ARRAY[` + privileges.LeaderInsertColumns + `]) AS col)
		AND has_column_privilege('app.river_leader', 'expires_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'DELETE')
		AND has_function_privilege('app.river_job_state_in_bitmask(bit, app.river_job_state)', 'EXECUTE')`

// CheckBaseWorkerAccess verifies that pool is writable and grants the baseline
// River worker privileges on app.river_job, app.river_queue, app.river_leader,
// and app.river_job_state_in_bitmask (excluding periodic enqueue grants).
func CheckBaseWorkerAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return RequiredAccessError(checkWorkerAccess(ctx, pool, false))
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
			return RequiredAccessError(err)
		}
	}
	if r.guardAttempts {
		if err := CheckAccess(ctx, pool, "SELECT "+enqueue.AttemptGuardSQL); err != nil {
			return startupError(ctx, err)
		}
	}
	if err := checkWorkerAccess(ctx, pool, len(r.periodic) != 0); err != nil {
		return startupError(ctx, err)
	}
	return nil
}

func (r *Registry) checkJobBindings(ctx context.Context, pool *pgxpool.Pool) error {
	queues := make(map[string]string, len(r.kinds))
	for kind, b := range r.kinds {
		queues[kind] = b.queue
		for _, alias := range b.aliases {
			queues[alias] = b.queue
		}
	}
	start := time.Now()
	var incompatible bool
	err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE $1::jsonb->>kind IS DISTINCT FROM queue
	)`, queues).Scan(&incompatible)
	if err = dbObserver(pool).Observe(ctx, "river_kinds", start, err); err != nil {
		return startupError(ctx, err)
	}
	if incompatible {
		return ErrUnknownKind
	}
	return nil
}

func startupError(ctx context.Context, err error) error {
	if errors.Is(err, ErrAccess) {
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if postgres.IsRequiredAccessFailure(err) {
		return databaseError{ErrAccess, err}
	}
	return databaseError{ErrStartup, err}
}
