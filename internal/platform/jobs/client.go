package jobs

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"math"
	"slices"
	"time"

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

type databaseError struct{ category, cause error }

func (e databaseError) Error() string    { return e.category.Error() }
func (e databaseError) GoString() string { return e.Error() }
func (e databaseError) Unwrap() []error  { return []error{e.category, e.cause} }

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	return CheckAccessFor(ctx, pool, "jobs_access", query, args...)
}

func mapAccessError(err error) error {
	if postgres.IsInsufficientPrivilege(err) {
		return databaseError{ErrAccess, err}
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
	if r.guardAttempts {
		if err := CheckAccess(ctx, pool, `SELECT EXISTS (SELECT FROM pg_trigger
			WHERE tgrelid='app.river_job'::regclass AND tgname='job_attempt_guard' AND tgenabled IN ('O','A'))`); err != nil {
			return err
		}
	}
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
	softStop, totalDrain := r.stopBudget()
	if softStop <= 0 || totalDrain <= softStop || totalDrain-softStop < r.drainReserve {
		return nil, registryError("invalid_stop_budget")
	}
	workers := river.NewWorkers()
	for _, kind := range slices.Sorted(maps.Keys(r.kinds)) {
		b := r.kinds[kind]
		if _, polled := r.queues[b.queue]; polled && !b.local {
			return nil, registryError("missing_queue_handler")
		}
		if err := b.add(workers); err != nil {
			return nil, err
		}
	}
	for _, check := range r.checks {
		if err := check(ctx); err != nil {
			return nil, err
		}
	}
	plugins := []rivertype.Plugin{enqueue.TracePlugin(), attemptMiddleware()}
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
	if _, err := client.PeriodicJobs().AddManySafely(r.periodic); err != nil {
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
