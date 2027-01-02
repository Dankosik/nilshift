package jobs

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/jobs/privileges"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/worker"
)

var (
	// ErrConfig identifies invalid worker configuration.
	ErrConfig = worker.ErrConfig
	// ErrRegistry identifies invalid or conflicting worker, queue, periodic,
	// or stop-budget registrations on a [Registry].
	ErrRegistry = errors.New("job_registry_invalid")
	// ErrUnknownKind indicates that app.river_job contains rows whose kind or
	// queue binding does not match any registered or declared kind in the
	// [Registry].
	ErrUnknownKind = errors.New("job_kind_unregistered")
	// ErrDrainTimeout indicates that active jobs or readiness probes did not
	// drain within the configured total drain window.
	ErrDrainTimeout = worker.ErrDrainTimeout
	// ErrAccess identifies a failed River database privilege or trigger check.
	ErrAccess = enqueue.ErrAccess
	// ErrStartup identifies a worker startup failure outside config, registry,
	// or privilege errors.
	ErrStartup = errors.New("job_startup_failed")
)

const (
	// DefaultJobTimeout is the per-attempt timeout configured on River clients
	// built from a [Registry].
	DefaultJobTimeout                = 10 * time.Second
	retainIndefinitely time.Duration = -1
)

type databaseError struct{ category, cause error }

func (e databaseError) Error() string    { return e.category.Error() }
func (e databaseError) GoString() string { return e.Error() }
func (e databaseError) Unwrap() []error  { return []error{e.category, e.cause} }

// CheckAccess evaluates a boolean SQL privilege check against pool under phase
// "jobs_access", wrapping access-denied errors with [ErrAccess].
func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	return CheckAccessFor(ctx, pool, "jobs_access", query, args...)
}

// RequiredAccessError wraps PostgreSQL required-access failures with
// [ErrAccess] when not already wrapped.
func RequiredAccessError(err error) error {
	if !errors.Is(err, ErrAccess) && postgres.IsRequiredAccessFailure(err) {
		return databaseError{ErrAccess, err}
	}
	return err
}

// CheckAccessFor evaluates a boolean SQL privilege check against pool under
// phase, wrapping access-denied errors with [ErrAccess].
func CheckAccessFor(ctx context.Context, pool *pgxpool.Pool, phase, query string, args ...any) error {
	obs := postgres.Observer{Pool: pool, Message: "jobs_database"}
	err := obs.CheckAccess(ctx, phase, query, args...)
	if postgres.IsAccessDenied(err) {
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
		if err := CheckAccess(ctx, pool, `SELECT EXISTS (SELECT FROM pg_trigger
			WHERE tgrelid='app.river_job'::regclass AND tgname='job_attempt_guard' AND tgenabled IN ('O','A'))`); err != nil {
			return RequiredAccessError(err)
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
	if postgres.IsRequiredAccessFailure(err) {
		return databaseError{ErrAccess, err}
	}
	return databaseError{ErrStartup, err}
}

func (r *Registry) checkJobBindings(ctx context.Context, pool *pgxpool.Pool) error {
	queues := make(map[string]string, len(r.kinds))
	for kind, b := range r.kinds {
		queues[kind] = b.queue
		for _, alias := range b.aliases {
			queues[alias] = b.queue
		}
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

// Validate freezes and checks all workers, queues, periodic schedules, and
// stop budgets in r without opening a database connection.
func (r *Registry) Validate() error {
	_, err := r.newProcess(context.Background(), new(pgxpool.Pool))
	return err
}

func validatePeriodicInsert(ctx context.Context, args river.JobArgs, opts *river.InsertOpts) error {
	validated := errors.New("stop before insert")
	stop := river.HookInsertBeginFunc(func(_ context.Context, job *rivertype.JobInsertParams) error {
		if job.MaxAttempts < 1 || job.MaxAttempts > math.MaxInt16 {
			return registryError("invalid_periodic_options")
		}
		return validated
	})
	client, err := river.NewClient(riverpgxv5.New(nil), &river.Config{
		MaxAttempts: enqueue.MaxAttempts, Plugins: []rivertype.Plugin{stop},
	})
	if err != nil {
		return registryError("invalid_river_config")
	}
	if _, err := client.InsertTx(ctx, nil, args, opts); !errors.Is(err, validated) {
		return registryError("invalid_periodic_options")
	}
	return nil
}

func (r *Registry) newProcess(ctx context.Context, pool *pgxpool.Pool) (*riverProcess, error) {
	if r == nil || pool == nil {
		return nil, ErrRegistry
	}
	if r.invalid != nil {
		return nil, r.invalid
	}
	if len(r.queues) == 0 {
		return nil, registryError("missing_queue_worker")
	}
	softStop, totalDrain, err := r.stopBudget()
	if err != nil {
		return nil, err
	}
	workers, err := r.workers(pool)
	if err != nil {
		return nil, err
	}
	periodic, err := r.periodicJobs(ctx)
	if err != nil {
		return nil, err
	}
	plugins := []rivertype.Plugin{enqueue.TracePlugin(), river.WorkerMiddlewareFunc(observeAttempt)}
	if r.guardAttempts {
		plugins = append(plugins, river.WorkerMiddlewareFunc(guardAttempt))
	}
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Schema:                      "app",
		Logger:                      slog.New(riverErrors{}),
		MaxAttempts:                 enqueue.MaxAttempts,
		JobTimeout:                  DefaultJobTimeout,
		RescueStuckJobsAfter:        time.Minute,
		SoftStopTimeout:             softStop,
		CancelledJobRetentionPeriod: retainIndefinitely,
		DiscardedJobRetentionPeriod: retainIndefinitely,
		CompletedJobRetentionPeriod: retainIndefinitely,
		ReindexerIndexNames:         []string{},
		FetchOnlyKnownKinds:         true,
		Workers:                     workers,
		Queues:                      maps.Clone(r.queues),
		Plugins:                     plugins,
	})
	if err != nil {
		return nil, registryError("invalid_river_config")
	}
	if _, err := client.PeriodicJobs().AddManySafely(periodic); err != nil {
		return nil, registryError("invalid_periodic_schedule")
	}
	return &riverProcess{client: client, pool: pool, totalDrain: totalDrain}, nil
}

type riverErrors struct{}

func (riverErrors) Enabled(_ context.Context, level slog.Level) bool { return level >= slog.LevelError }
func (h riverErrors) WithAttrs([]slog.Attr) slog.Handler             { return h }
func (h riverErrors) WithGroup(string) slog.Handler                  { return h }

func (riverErrors) Handle(ctx context.Context, record slog.Record) error {
	operation := "unknown"
	if source := record.Source(); source != nil {
		operation = source.Function
	}
	slog.ErrorContext(ctx, "river internal error", "operation", operation)
	return nil
}
