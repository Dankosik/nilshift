package jobs

import (
	"cmp"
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
	"example.com/backend/internal/platform/proc"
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

type StartupDiagnostic struct {
	Text  string
	Phase error
}

func StartupReason(err error) string {
	if diagnostic, ok := KnownStartupReason(err); ok {
		return diagnostic.Text
	}
	return ErrStartup.Error()
}

func KnownStartupReason(err error) (StartupDiagnostic, bool) {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		return KnownStartupReason(failure.Primary)
	}
	for _, phase := range []error{ErrDrainTimeout, proc.ErrDrain, proc.ErrCleanupTimeout, proc.ErrCleanup, proc.ErrAssembly, proc.ErrRegistration} {
		if errors.Is(err, phase) {
			return StartupDiagnostic{Text: phase.Error(), Phase: phase}, true
		}
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return StartupDiagnostic{Text: diagnostic}, true
	}
	switch {
	case errors.Is(err, ErrRegistry):
		return StartupDiagnostic{Text: ErrRegistry.Error()}, true
	case errors.Is(err, ErrUnknownKind):
		return StartupDiagnostic{Text: "job_kind_unregistered, restore a worker with compatible job decoders before retrying"}, true
	case errors.Is(err, ErrAccess):
		return StartupDiagnostic{Text: ErrAccess.Error()}, true
	case errors.Is(err, context.Canceled):
		return StartupDiagnostic{Text: "startup_canceled"}, true
	case errors.Is(err, context.DeadlineExceeded):
		return StartupDiagnostic{Text: "startup_timeout"}, true
	case errors.Is(err, ErrStartup), errors.Is(err, worker.ErrStartup):
		return StartupDiagnostic{Text: ErrStartup.Error()}, true
	default:
		return StartupDiagnostic{}, false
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
	return CheckAccessFor(ctx, pool, "jobs_access", query, args...)
}

func CheckAccessFor(ctx context.Context, pool *pgxpool.Pool, phase, query string, args ...any) error {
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

type Runner struct {
	Ready        func(context.Context) bool
	BeforeIntake worker.BeforeIntake
}

func Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	return (Runner{}).Run(ctx, pool, r)
}

func (runner Runner) Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	startup, cancel := worker.StartupContext(ctx)
	defer cancel()
	run, err := runner.prepare(startup, pool, r)
	if err != nil {
		return err
	}
	return run(ctx, cancel)
}

func (runner Runner) prepare(startup context.Context, pool *pgxpool.Pool, r *Registry) (worker.Launch, error) {
	if err := startup.Err(); err != nil {
		return nil, err
	}
	if r == nil || r.invalid || len(r.queues) == 0 || pool == nil {
		return nil, ErrRegistry
	}
	softStop, totalDrain := softStopTimeout, drainTimeout
	if r.softStop != 0 || r.totalDrain != 0 {
		if r.softStop <= 0 || r.totalDrain <= r.softStop {
			return nil, ErrRegistry
		}
		softStop, totalDrain = r.softStop, r.totalDrain
	}
	cleaner := new(riverCleanerLogHandler)
	client, err := r.newClient(pool, softStop, cleaner)
	if err != nil {
		return nil, err
	}
	if err := r.access(startup, pool); err != nil {
		return nil, err
	}
	if err := r.checkKinds(startup, pool); err != nil {
		return nil, err
	}
	return func(ctx context.Context, started func()) error {
		if err := startup.Err(); err != nil {
			return err
		}
		signal := worker.NewReadiness(ctx)
		if runner.BeforeIntake != nil {
			if err := runner.BeforeIntake(startup, signal.Ready); err != nil || startup.Err() != nil {
				signal.Close()
				return cmp.Or(startup.Err(), err)
			}
		}
		cleaner.reportRetention(ctx, pool.Config().ConnConfig.Database, client, r.effectiveCompletedRetention())
		process := riverProcess{
			client: client, pool: pool, totalDrain: totalDrain, signal: signal,
			ready: func(probe context.Context) bool {
				return r.access(probe, pool) == nil && (r.Ready == nil || r.Ready(probe)) &&
					(runner.Ready == nil || runner.Ready(probe))
			},
		}
		return process.serve(ctx, startup, started)
	}, nil
}

func (r *Registry) access(ctx context.Context, pool *pgxpool.Pool) error {
	if r.CheckAccess != nil {
		if err := r.CheckAccess(ctx); err != nil {
			return err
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

type riverProcess struct {
	client     *river.Client[pgx.Tx]
	pool       *pgxpool.Pool
	totalDrain time.Duration
	signal     *worker.Readiness
	ready      func(context.Context) bool
}

func (p riverProcess) serve(ctx, startup context.Context, notify func()) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	started := make(chan error, 1)
	go func() {
		start := time.Now()
		err := p.client.Start(run)
		obs := postgres.Observer{Pool: p.pool, Message: "jobs_database"}
		started <- obs.Observe(startup, "river_start", start, err)
	}()
	var startupErr error
	var pendingStart <-chan error
	select {
	case err := <-started:
		if err != nil {
			p.signal.Close()
			return startupError(startup, err)
		}
		startupErr = startup.Err()
	case <-startup.Done():
		startupErr = startup.Err()
		pendingStart = started
	}
	if startupErr == nil {
		notify()
		stopped := p.client.Stopped()
		p.signal.Start(func(probe context.Context) bool {
			return running(stopped) && p.ready(probe) && running(stopped)
		})
		select {
		case <-stopped:
		case <-ctx.Done():
		}
	}
	readinessDrained := p.signal.Close()
	cancel()
	return p.drain(pendingStart, readinessDrained, startupErr)
}

func (p riverProcess) drain(pendingStart <-chan error, readinessDrained <-chan struct{}, startupErr error) error {
	drainFailure := ErrDrainTimeout
	if startupErr != nil {
		drainFailure = &proc.StartupError{Primary: startupErr, Cleanup: ErrDrainTimeout}
	}
	timer := time.NewTimer(p.totalDrain)
	defer timer.Stop()
	if pendingStart != nil {
		select {
		case err := <-pendingStart:
			if err != nil {
				return startupErr
			}
		case <-timer.C:
			return drainFailure
		}
	}
	select {
	case <-p.client.Stopped():
	case <-timer.C:
		return drainFailure
	}
	select {
	case <-readinessDrained:
		return startupErr
	case <-timer.C:
		return drainFailure
	}
}

func running(stopped <-chan struct{}) bool {
	select {
	case <-stopped:
		return false
	default:
		return true
	}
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
	queues := make(map[string]string, len(r.kinds))
	for kind, b := range r.kinds {
		queues[kind] = b.queue
	}
	obs := postgres.Observer{Pool: pool, Message: "jobs_database"}
	start := time.Now()
	var unknown bool
	err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE CASE
			WHEN $1::jsonb->>kind='' THEN queue=ANY($2::text[])
			ELSE $1::jsonb->>kind IS DISTINCT FROM queue END
	)`, queues, slices.Collect(maps.Keys(r.queues))).Scan(&unknown)
	if err = obs.Observe(ctx, "river_kinds", start, err); err != nil {
		return startupError(ctx, err)
	}
	if unknown {
		return ErrUnknownKind
	}
	return nil
}

func (r *Registry) effectiveCompletedRetention() time.Duration {
	return cmp.Or(r.completedRetention, retainIndefinitely)
}

type riverCleanerLogHandler struct {
	identity [3]slog.Attr
}

func (h *riverCleanerLogHandler) reportRetention(ctx context.Context, database string, client *river.Client[pgx.Tx], retention time.Duration) {
	h.identity = [3]slog.Attr{
		slog.String("database", database),
		slog.String("schema", client.Schema()),
		slog.String("client_id", client.ID()),
	}
	mode := "cleanup"
	if retention == retainIndefinitely {
		mode = "hold"
	}
	h.log(ctx, slog.LevelInfo, "river retention",
		slog.String("mode", mode),
		slog.Int64("completed_retention_ns", retention.Nanoseconds()),
	)
}

func (h *riverCleanerLogHandler) log(ctx context.Context, level slog.Level, message string, attrs ...slog.Attr) {
	slog.LogAttrs(ctx, level, message, append(h.identity[:], attrs...)...)
}

func (h *riverCleanerLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *riverCleanerLogHandler) WithGroup(string) slog.Handler      { return h }
func (*riverCleanerLogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo
}

func (h *riverCleanerLogHandler) Handle(ctx context.Context, record slog.Record) error {
	switch record.Message {
	case "maintenance.JobCleaner: Error cleaning jobs":
		h.log(ctx, slog.LevelError, "river cleanup",
			slog.String("reason", "job_cleaner_failed"),
			slog.String("outcome", "unknown"),
		)
	case "maintenance.JobCleaner: Ran successfully":
		record.Attrs(func(a slog.Attr) bool {
			if a.Key == "num_jobs_deleted" && a.Value.Kind() == slog.KindInt64 && a.Value.Int64() > 0 {
				h.log(ctx, slog.LevelInfo, "river cleanup",
					slog.String("outcome", "ok"),
					slog.Int64("deleted_count", a.Value.Int64()),
					slog.Time("last_success_at", record.Time.UTC()),
				)
				return false
			}
			return true
		})
	}
	return nil
}

func (r *Registry) newClient(pool *pgxpool.Pool, softStop time.Duration, cleaner *riverCleanerLogHandler) (*river.Client[pgx.Tx], error) {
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
		Logger:                      slog.New(cleaner),
		MaxAttempts:                 enqueue.MaxAttempts,
		JobTimeout:                  DefaultJobTimeout,
		RescueStuckJobsAfter:        time.Minute,
		SoftStopTimeout:             softStop,
		CancelledJobRetentionPeriod: retainIndefinitely,
		DiscardedJobRetentionPeriod: retainIndefinitely,
		CompletedJobRetentionPeriod: r.effectiveCompletedRetention(),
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
