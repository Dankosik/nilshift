package jobs

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

var (
	ErrPruneConfig = errors.New("job_prune_invalid")
	ErrPrune       = errors.New("job_prune_failed")
)

type CompletedScope struct {
	Queue string
	Kind  string
}

type PruneMode string

const (
	PruneOff     PruneMode = "off"
	PrunePreview PruneMode = "preview"
	PruneExecute PruneMode = "execute"
)

type PruneOptions struct {
	Mode           PruneMode
	ApprovedBefore time.Time
	BatchSize      int
}

type PruneResult struct {
	Mode                  PruneMode  `json:"mode"`
	Outcome               string     `json:"outcome"`
	DurationSeconds       float64    `json:"duration_seconds"`
	EligibleCount         *int64     `json:"eligible_count,omitempty"`
	OldestEligibleSeconds *float64   `json:"oldest_eligible_seconds,omitempty"`
	HeldCount             *int64     `json:"held_count,omitempty"`
	NotDueCount           *int64     `json:"not_due_count,omitempty"`
	DeletedCount          *int       `json:"deleted_count,omitempty"`
	LastSuccessAt         *time.Time `json:"last_success_at,omitempty"`
}

func PruneCompleted(ctx context.Context, pool *pgxpool.Pool, scope CompletedScope, options PruneOptions) (result PruneResult, err error) {
	start := time.Now()
	defer func() { result.DurationSeconds = time.Since(start).Seconds() }()
	result.Outcome = "error"
	switch mode := cmp.Or(options.Mode, PruneOff); mode {
	case PruneOff:
		result.Mode, result.Outcome = mode, "skipped"
		return result, nil
	case PrunePreview, PruneExecute:
		result.Mode = mode
	default:
		return result, ErrPruneConfig
	}
	cutoff := options.ApprovedBefore.Truncate(time.Microsecond)
	if _, bounded := ctx.Deadline(); !bounded || pool == nil ||
		strings.TrimSpace(scope.Queue) == "" || strings.TrimSpace(scope.Kind) == "" ||
		options.BatchSize < 1 || options.BatchSize > 10_000 || cutoff.IsZero() || !cutoff.Before(start) {
		return result, ErrPruneConfig
	}
	var data PruneResult
	if result.Mode == PrunePreview {
		err = pool.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE state='completed' AND finalized_at < $3),
			extract(epoch FROM $3::timestamptz - min(finalized_at) FILTER (WHERE state='completed' AND finalized_at < $3))::float8,
			count(*) FILTER (WHERE state <> 'completed'),
			count(*) FILTER (WHERE state='completed' AND finalized_at >= $3)
			FROM app.river_job WHERE queue=$1 AND kind=$2`, scope.Queue, scope.Kind, cutoff).
			Scan(&data.EligibleCount, &data.OldestEligibleSeconds, &data.HeldCount, &data.NotDueCount)
	} else {
		data.DeletedCount, err = deleteCompleted(ctx, pool, scope, cutoff, options.BatchSize)
	}
	switch {
	case err == nil:
		data.Mode, data.Outcome = result.Mode, "ok"
		if data.Mode == PruneExecute {
			data.LastSuccessAt = new(time.Now().UTC())
		}
		return data, nil
	case errors.Is(err, postgres.ErrCommitUnknown):
		result.Outcome = "unknown"
		return result, postgres.ErrCommitUnknown
	case ctx.Err() != nil:
		result.Outcome = "canceled"
		return result, ctx.Err()
	case postgres.IsInsufficientPrivilege(err):
		return result, ErrAccess
	default:
		return result, ErrPrune
	}
}

func deleteCompleted(ctx context.Context, pool *pgxpool.Pool, scope CompletedScope, cutoff time.Time, batchSize int) (*int, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	params := river.NewJobDeleteManyParams().
		Queues(scope.Queue).Kinds(scope.Kind).States(rivertype.JobStateCompleted).
		Where("finalized_at < @cutoff", river.NamedArgs{"cutoff": cutoff}).
		First(batchSize)
	var count int
	err = postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		deleted, err := client.JobDeleteManyTx(ctx, tx, params)
		if err != nil {
			return err
		}
		count = len(deleted.Jobs)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &count, nil
}
