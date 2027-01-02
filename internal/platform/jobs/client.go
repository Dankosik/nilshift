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

func newPeriodicValidator() (func(context.Context, river.JobArgs, *river.InsertOpts) error, error) {
	validated := errors.New("stop before insert")
	stop := river.HookInsertBeginFunc(func(_ context.Context, job *rivertype.JobInsertParams) error {
		if job.MaxAttempts < 1 || job.MaxAttempts > math.MaxInt16 {
			return registryError("invalid_periodic_options")
		}
		return validated
	})
	client, err := river.NewClient(riverpgxv5.New(nil), &river.Config{
		MaxAttempts: enqueue.MaxAttempts,
		Logger:      slog.New(slog.DiscardHandler),
		Plugins:     []rivertype.Plugin{stop},
	})
	if err != nil {
		return nil, registryError("invalid_river_config")
	}
	return func(ctx context.Context, args river.JobArgs, opts *river.InsertOpts) error {
		if _, err := client.InsertTx(ctx, nil, args, opts); !errors.Is(err, validated) {
			return registryError("invalid_periodic_options")
		}
		return nil
	}, nil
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
