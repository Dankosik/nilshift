package jobs

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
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

func StartupReason(err error) string {
	if reason, ok := KnownStartupReason(err); ok {
		return reason
	}
	return ErrStartup.Error()
}

func KnownStartupReason(err error) (string, bool) {
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic, true
	}
	switch {
	case errors.Is(err, ErrRegistry):
		return ErrRegistry.Error(), true
	case errors.Is(err, ErrUnknownKind):
		return "job_kind_unregistered, restore a worker with compatible job decoders before retrying", true
	case errors.Is(err, ErrAccess):
		return ErrAccess.Error(), true
	case errors.Is(err, ErrDrainTimeout):
		return ErrDrainTimeout.Error(), true
	case errors.Is(err, context.Canceled):
		return "startup_canceled", true
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout", true
	case errors.Is(err, ErrStartup), errors.Is(err, worker.ErrStartup):
		return ErrStartup.Error(), true
	default:
		return "", false
	}
}

const (
	DefaultJobTimeout                = 10 * time.Second
	retainIndefinitely time.Duration = -1
	softStopTimeout                  = time.Second
	drainTimeout                     = 3 * time.Second
)

type accessError struct{ cause error }

func (accessError) Error() string     { return ErrAccess.Error() }
func (e accessError) Unwrap() []error { return []error{ErrAccess, e.cause} }

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	return checkAccess(ctx, pool, "jobs_access", query, args...)
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool, phase, query string, args ...any) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, pool, query, args...)
	obs := postgres.Observer{Pool: pool, Message: "jobs_database"}
	err = obs.Observe(ctx, phase, start, err)
	if postgres.IsInsufficientPrivilege(err) {
		return accessError{err}
	}
	if errors.Is(err, postgres.ErrTarget) {
		return ErrAccess
	}
	return err
}

const workerAccessSQL = `has_table_privilege('app.river_job', 'SELECT')
		AND has_table_privilege('app.river_job', 'DELETE')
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

func CheckWorkerAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return checkWorkerAccess(ctx, pool, false)
}

func checkWorkerAccess(ctx context.Context, pool *pgxpool.Pool, periodic bool) error {
	if err := checkAccess(ctx, pool, "river_writable", "SELECT "+postgres.WritableSQL); err != nil {
		return err
	}
	return checkAccess(ctx, pool, "river_access", "SELECT "+workerAccessSQL+
		" AND (NOT $1::boolean OR ("+enqueue.InsertAccess+"))", periodic)
}

type Runner struct {
	CheckAccess func(context.Context) error
	Ready       func(context.Context) bool
	Prepare     worker.Prepare
}

func Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	return (Runner{}).Run(ctx, pool, r)
}

func (runner Runner) Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	startup, cancelStartup := worker.StartupContext(ctx)
	defer cancelStartup()
	if pool == nil || r == nil || r.invalid || len(r.queues) == 0 {
		return ErrRegistry
	}
	softStop, totalDrain := softStopTimeout, drainTimeout
	if r.softStop != 0 || r.totalDrain != 0 {
		if r.softStop <= 0 || r.totalDrain <= r.softStop {
			return ErrRegistry
		}
		softStop, totalDrain = r.softStop, r.totalDrain
	}
	client, err := r.newClient(pool, softStop)
	if err != nil {
		return err
	}
	if err := r.checkKinds(startup, pool); err != nil {
		return err
	}
	periodic := len(r.periodic) != 0
	access := func(check context.Context) error { return runner.access(check, pool, periodic) }
	signal := worker.NewReadiness(ctx)
	if err := runner.preflight(startup, access, signal.Ready); err != nil {
		signal.Close()
		return err
	}
	life, stop := context.WithCancel(ctx)
	defer stop()
	interrupt := context.AfterFunc(startup, stop)
	start := time.Now()
	err = client.Start(life)
	interrupt()
	startErr := startup.Err()
	obs := postgres.Observer{Pool: pool, Message: "jobs_database"}
	err = obs.Observe(startup, "river_start", start, err)
	cancelStartup()
	if err != nil {
		signal.Close()
		if startErr != nil {
			return startErr
		}
		return startupError(ctx, err)
	}
	stopped := client.Stopped()
	if startErr == nil {
		signal.Start(func(probe context.Context) bool {
			return running(stopped) && access(probe) == nil &&
				(runner.Ready == nil || runner.Ready(probe)) && running(stopped)
		})
		select {
		case <-stopped:
		case <-ctx.Done():
		}
	}
	drained := signal.Close()
	stop()
	return drain(stopped, drained, totalDrain, startErr)
}

func drain(stopped, drained <-chan struct{}, totalDrain time.Duration, startErr error) error {
	timer := time.NewTimer(totalDrain)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		return ErrDrainTimeout
	}
	select {
	case <-drained:
		return startErr
	case <-timer.C:
		return ErrDrainTimeout
	}
}

func (runner Runner) access(ctx context.Context, pool *pgxpool.Pool, periodic bool) error {
	if err := checkWorkerAccess(ctx, pool, periodic); err != nil {
		if errors.Is(err, ErrAccess) {
			return err
		}
		return startupError(ctx, err)
	}
	if runner.CheckAccess != nil {
		return runner.CheckAccess(ctx)
	}
	return nil
}

func running(stopped <-chan struct{}) bool {
	select {
	case <-stopped:
		return false
	default:
		return true
	}
}

func (runner Runner) preflight(ctx context.Context, access func(context.Context) error, ready func(context.Context) bool) error {
	err := access(ctx)
	if err == nil && ctx.Err() == nil && runner.Prepare != nil {
		err = runner.Prepare(ctx, ready)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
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

func (r *Registry) checkKinds(ctx context.Context, pool *pgxpool.Pool) error {
	obs := postgres.Observer{Pool: pool, Message: "jobs_database"}
	start := time.Now()
	var unknown bool
	err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE kind <> ALL($1::text[])
	)`, slices.Collect(maps.Keys(r.queueByKind))).Scan(&unknown)
	if err = obs.Observe(ctx, "river_kinds", start, err); err != nil {
		return startupError(ctx, err)
	}
	if unknown {
		return ErrUnknownKind
	}
	return nil
}

func (r *Registry) newClient(pool *pgxpool.Pool, softStop time.Duration) (*river.Client[pgx.Tx], error) {
	workers := river.NewWorkers()
	for _, add := range r.add {
		if err := add(workers); err != nil {
			return nil, ErrRegistry
		}
	}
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
		CompletedJobRetentionPeriod: 7 * 24 * time.Hour,
		ReindexerIndexNames:         []string{},
		FetchOnlyKnownKinds:         true,
		Workers:                     workers,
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
