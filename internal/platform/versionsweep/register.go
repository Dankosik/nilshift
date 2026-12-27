package versionsweep

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/configerr"
)

type Config struct {
	S3              s3store.Config `yaml:"S3"`
	HistoryVerified bool           `yaml:"HistoryVerified"`
	DeleteVersions  bool           `yaml:"DeleteVersions"`
}

type Prepared struct {
	store      *s3store.Store
	deleting   bool
	pageBudget time.Duration
}

func Prepare(scope *proc.Scope, c Config) (*Prepared, error) {
	if !c.HistoryVerified {
		return nil, jobs.ErrConfig.Field("HistoryVerified", configerr.Required)
	}
	if c.S3.RequestTimeoutMillis >= (jobs.DefaultJobTimeout-pageStateAndCursorBudget).Milliseconds()/pageRequests {
		return nil, jobs.ErrConfig.Field("S3.RequestTimeoutMillis", configerr.Conflict)
	}
	store, err := s3store.New(c.S3)
	if err != nil {
		return nil, errors.Join(jobs.ErrConfig, err)
	}
	if err := scope.OwnClose(store.CloseIdleConnections); err != nil {
		return nil, err
	}
	return &Prepared{store: store, deleting: c.DeleteVersions, pageBudget: pageBudget(store.RequestTimeout())}, nil
}

func (p *Prepared) Open(ctx context.Context, pool *pgxpool.Pool, policy Policy) (*Reconciler, error) {
	if p == nil || p.store == nil || pool == nil || !s3store.ValidPrefix(policy.Prefix) || policy.CheckAccess == nil || policy.ExpireTx == nil || policy.State == nil {
		return nil, jobs.ErrConfig
	}
	w := &Reconciler{pool: pool, prepared: p, policy: policy}
	if err := w.checkAccess(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *Reconciler) checkAccess(ctx context.Context) error {
	if err := w.policy.CheckAccess(ctx, w.pool); err != nil {
		return err
	}
	return w.policy.CursorTable.CheckAccess(ctx, w.pool)
}

func Register[T river.JobArgs](registry *jobs.Registry, queue string, w *Reconciler) error {
	if registry == nil || w == nil || w.prepared == nil || queue == "" {
		return jobs.ErrConfig
	}
	registry.Require(w.checkAccess)
	registry.SetStopBudget(jobs.DefaultJobTimeout, jobs.DefaultJobTimeout+2*time.Second)
	jobs.Register(registry, queue, 1, river.WorkFunc(func(ctx context.Context, job *river.Job[T]) error {
		report, err := w.Run(ctx, 64)
		outcome := "ok"
		if err != nil {
			outcome = err.Error()
		}
		fields := []any{
			"job_id", job.ID, "attempt", job.Attempt, "outcome", outcome, "cursor_table", w.policy.CursorTable.table(),
			"deleting", w.prepared.deleting, "expired", report.Expired, "oldest_due_seconds", report.OldestDueSeconds,
			"pages", report.Pages, "candidates", len(report.Candidates), "deleted", report.Deleted, "discrepancies", report.Discrepancies,
			"complete", report.Complete, "last_complete", report.LastComplete,
		}
		if report.DatabaseStage != "" {
			fields = append(fields, "database_stage", string(report.DatabaseStage))
		}
		slog.InfoContext(ctx, "version reconciliation", fields...)
		return err
	}))
	jobs.RegisterPeriodic[T](registry, queue, time.Minute)
	return nil
}
