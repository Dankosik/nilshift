package cleanup

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres        postgres.Config   `yaml:"Postgres"`
	S3              s3store.Config    `yaml:"S3"`
	HistoryVerified bool              `yaml:"HistoryVerified"`
	DeleteObjects   bool              `yaml:"DeleteObjects"`
	Telemetry       *telemetry.Config `yaml:"Telemetry"`
}

type args struct{}

func (args) Kind() string { return "attachment_reconcile_v1" }

func (args) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "attachments"} }

type Worker struct {
	pool     *pgxpool.Pool
	store    *s3store.Store
	deleting bool
}

func Open(scope *proc.Scope, c Config) (*Worker, error) {
	if !c.HistoryVerified {
		return nil, jobs.ErrConfig.Field("HistoryVerified", configerr.Required)
	}
	if !c.DeleteObjects {
		return &Worker{}, nil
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
	return &Worker{store: store, deleting: true}, nil
}

func Prepare(_ context.Context, c Config, scope *proc.Scope) (jobs.Assemble, error) {
	w, err := Open(scope, c)
	if err != nil {
		return nil, err
	}
	return func(_ context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		w.pool = pool
		registry := jobs.NewRegistry()
		registry.Require(func(ctx context.Context) error { return CheckAccess(ctx, pool) })
		registry.SetStopBudget(jobs.DefaultJobTimeout, jobs.DefaultJobTimeout+2*time.Second)
		jobs.RegisterWorker(registry, 1, river.WorkFunc(func(ctx context.Context, job *river.Job[args]) error {
			report, err := w.Run(ctx, 64)
			outcome := "ok"
			if err != nil {
				outcome = err.Error()
			}
			slog.InfoContext(ctx, "attachment cleanup",
				"job_id", job.ID, "attempt", job.Attempt, "outcome", outcome, "deleting", w.deleting,
				"expired", report.Expired, "candidates", report.Candidates, "deleted", report.Deleted,
				"oldest_due_seconds", report.OldestDueSeconds)
			return err
		}))
		jobs.Periodic[args](registry, time.Minute)
		return registry, nil
	}, nil
}

func (w *Worker) Bind(ctx context.Context, pool *pgxpool.Pool) error {
	if err := CheckAccess(ctx, pool); err != nil {
		return err
	}
	w.pool = pool
	return nil
}

type failure string

func (e failure) Error() string     { return string(e) }
func (e failure) JobReason() string { return string(e) }

const (
	errDatabase      failure = "attachment_database_failure"
	ErrDeleteUnknown failure = "attachment_delete_unknown"
)

type Report struct {
	Expired             int64
	OldestDueSeconds    float64
	Candidates, Deleted int
}

func (w *Worker) Run(ctx context.Context, limit int) (Report, error) {
	var report Report
	if w.pool == nil || limit < 1 {
		return report, jobs.ErrConfig
	}
	ctx, cancel := context.WithTimeout(ctx, jobs.DefaultJobTimeout)
	defer cancel()
	if !w.deleting {
		err := w.pool.QueryRow(ctx, `SELECT count(*) FROM app.attachment_upload WHERE
   (state IN ('open','verified') AND expires_at<=statement_timestamp())
   OR (state='expired' AND next_cleanup_at<=statement_timestamp())`).Scan(&report.Candidates)
		if err != nil {
			return Report{}, errDatabase
		}
		return report, nil
	}
	err := postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		report, err = Expire(ctx, tx, 100)
		return err
	})
	if err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) {
			return Report{}, postgres.ErrCommitUnknown
		}
		if ctx.Err() != nil {
			return Report{}, ctx.Err()
		}
		return Report{}, errDatabase
	}
	deadline, _ := ctx.Deadline()
	var outcome error
	for range limit {
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		if time.Until(deadline) < w.store.RequestTimeout() {
			if report.Candidates == 0 {
				return report, context.DeadlineExceeded
			}
			break
		}
		var key string
		var retry time.Time
		err = w.pool.QueryRow(ctx, `WITH due AS (
    SELECT upload_id FROM app.attachment_upload WHERE state='expired' AND next_cleanup_at<=statement_timestamp()
    ORDER BY next_cleanup_at,upload_id LIMIT 1 FOR UPDATE SKIP LOCKED
   )
   UPDATE app.attachment_upload u SET next_cleanup_at=clock_timestamp()+interval '1 minute'
   FROM due WHERE u.upload_id=due.upload_id AND u.state='expired'
   RETURNING u.object_key,u.next_cleanup_at`).Scan(&key, &retry)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			return report, errDatabase
		}
		report.Candidates++
		if err := w.store.Delete(ctx, key); err != nil {
			outcome = ErrDeleteUnknown
			if ctx.Err() != nil {
				break
			}
			continue
		}
		report.Deleted++
		if _, err := w.pool.Exec(ctx, `UPDATE app.attachment_upload SET next_cleanup_at=clock_timestamp()+interval '1 day'
    WHERE state='expired' AND object_key=$1 AND next_cleanup_at=$2`, key, retry); err != nil {
			return report, errDatabase
		}
	}
	return report, outcome
}
