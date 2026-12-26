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
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres       postgres.Config   `yaml:"Postgres"`
	S3             s3store.Config    `yaml:"S3"`
	DeleteVersions bool              `yaml:"DeleteVersions"`
	Telemetry      *telemetry.Config `yaml:"Telemetry"`
}

type args struct{}

func (args) Kind() string { return "attachment_reconcile_v1" }

func Serve(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	w, err := Open(pool, cfg)
	if err != nil {
		return err
	}
	defer w.Close()
	registry := jobs.NewRegistry()
	jobs.Register(registry, "attachments", 1, river.WorkFunc(w.work))
	jobs.RegisterPeriodic[args](registry, "attachments", time.Minute)
	return jobs.Run(ctx, pool, registry)
}

type Reconciler struct {
	pool           *pgxpool.Pool
	store          *s3store.Store
	bucket         string
	deleting       bool
	requestTimeout time.Duration
}

const maxPageS3Requests = 3

func Open(pool *pgxpool.Pool, cfg Config) (*Reconciler, error) {
	if pool == nil {
		return nil, jobs.ErrConfig
	}
	if cfg.S3.RequestTimeoutMillis >= jobs.DefaultJobTimeout.Milliseconds()/maxPageS3Requests {
		return nil, jobs.ErrConfig.Field("S3.RequestTimeoutMillis", configerr.Conflict)
	}
	store, err := s3store.New(cfg.S3)
	if err != nil {
		return nil, errors.Join(jobs.ErrConfig, err)
	}
	return &Reconciler{
		pool: pool, store: store, bucket: cfg.S3.Bucket, deleting: cfg.DeleteVersions,
		requestTimeout: time.Duration(cfg.S3.RequestTimeoutMillis) * time.Millisecond,
	}, nil
}

func (w *Reconciler) Close() { w.store.CloseIdleConnections() }

type CandidateVersion struct {
	Key, VersionID string
}

func (CandidateVersion) String() string       { return "[redacted]" }
func (CandidateVersion) GoString() string     { return "cleanup.CandidateVersion{[redacted]}" }
func (CandidateVersion) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Report struct {
	Expired                       int64
	OldestDueSeconds              float64
	Candidates                    []CandidateVersion
	Discrepancies, Deleted, Pages int
	Complete                      bool
}

func (w *Reconciler) work(ctx context.Context, job *river.Job[args]) error {
	report, err := w.Run(ctx, 64)
	outcome := "ok"
	if err != nil {
		outcome = err.Error()
	}
	slog.InfoContext(ctx, "attachment reconciliation", "job_id", job.ID, "attempt", job.Attempt,
		"outcome", outcome, "deleting", w.deleting,
		"expired", report.Expired, "oldest_due_seconds", report.OldestDueSeconds, "pages", report.Pages,
		"candidates", len(report.Candidates), "deleted", report.Deleted, "discrepancies", report.Discrepancies,
		"complete", report.Complete)
	return err
}

type scanError string

func (e scanError) Error() string     { return string(e) }
func (e scanError) JobReason() string { return string(e) }

const (
	errDB     scanError = "attachment_database_failure"
	errList   scanError = "attachment_list_failure"
	errHead   scanError = "attachment_head_failure"
	errDelete scanError = "attachment_delete_failure"
)

func (w *Reconciler) Run(ctx context.Context, pages int) (Report, error) {
	var report Report
	var expired int64
	err := postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		expired, err = Expire(ctx, tx, 100)
		return err
	})
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return report, postgres.ErrCommitUnknown
	}
	if err != nil {
		return report, errDB
	}
	report.Expired = expired
	var revision int64
	var pos markers
	err = w.pool.QueryRow(ctx, `SELECT revision,
        CASE WHEN deleting=$1 THEN key_marker END, CASE WHEN deleting=$1 THEN version_marker END,
        COALESCE((SELECT extract(epoch FROM clock_timestamp()-expires_at)
            FROM app.attachment_upload WHERE state IN ('open','verified') AND expires_at <= clock_timestamp()
            ORDER BY expires_at LIMIT 1),0)::float8
        FROM app.attachment_scan`, w.deleting).Scan(&revision, &pos.key, &pos.version, &report.OldestDueSeconds)
	if err != nil {
		return report, errDB
	}
	for range pages {
		if end, ok := ctx.Deadline(); ok && report.Pages > 0 && time.Until(end) < maxPageS3Requests*w.requestTimeout {
			break
		}
		step, err := w.page(ctx, pos, &report)
		if err != nil {
			return report, err
		}
		complete := !step.more
		tag, err := w.pool.Exec(ctx, `UPDATE app.attachment_scan SET revision=revision+1,
            key_marker=$2,version_marker=$3,deleting=$4,
            completed_at=CASE WHEN $5 THEN clock_timestamp() ELSE completed_at END
            WHERE revision=$1`, revision, step.next.key, step.next.version, w.deleting, complete)
		if err != nil {
			return report, errDB
		}
		if tag.RowsAffected() == 0 {
			break
		}
		report.Pages++
		report.Complete = complete
		if complete {
			break
		}
		revision++
		pos = step.next
	}
	return report, nil
}
