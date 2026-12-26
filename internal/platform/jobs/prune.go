package jobs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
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
	Mode                       PruneMode
	ApprovedFinalizationCutoff time.Time
	BatchSize                  int
}

type PruneResult struct {
	Mode                  PruneMode  `json:"mode"`
	Outcome               string     `json:"outcome"`
	DurationSeconds       float64    `json:"duration_seconds"`
	EligibleCount         *int64     `json:"eligible_count,omitempty"`
	OldestEligibleSeconds *float64   `json:"oldest_eligible_seconds,omitempty"`
	NonCompletedCount     *int64     `json:"held_count,omitempty"`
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
		return result, fmt.Errorf("%w: invalid mode", ErrPruneConfig)
	}
	cutoff := options.ApprovedFinalizationCutoff.Truncate(time.Microsecond)
	switch _, bounded := ctx.Deadline(); {
	case !bounded:
		return result, fmt.Errorf("%w: deadline required", ErrPruneConfig)
	case pool == nil:
		return result, fmt.Errorf("%w: pool required", ErrPruneConfig)
	case strings.TrimSpace(scope.Queue) == "":
		return result, fmt.Errorf("%w: queue required", ErrPruneConfig)
	case strings.TrimSpace(scope.Kind) == "":
		return result, fmt.Errorf("%w: kind required", ErrPruneConfig)
	case options.BatchSize < 1 || options.BatchSize > 10_000:
		return result, fmt.Errorf("%w: batch size must be between 1 and 10000", ErrPruneConfig)
	case cutoff.IsZero():
		return result, fmt.Errorf("%w: approved finalization cutoff required", ErrPruneConfig)
	case !cutoff.Before(start):
		return result, fmt.Errorf("%w: approved finalization cutoff must be in the past", ErrPruneConfig)
	}
	data := result
	if result.Mode == PrunePreview {
		err = previewCompleted(ctx, pool, scope, cutoff, &data)
	} else {
		var deleted int
		deleted, err = deleteCompleted(ctx, pool, scope, cutoff, options.BatchSize)
		if err == nil {
			data.DeletedCount = &deleted
			data.LastSuccessAt = new(time.Now().UTC())
		}
	}
	if err == nil {
		data.Outcome = "ok"
		return data, nil
	}
	if errors.Is(err, postgres.ErrCommitUnknown) {
		result.Outcome = "unknown"
		return result, postgres.ErrCommitUnknown
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		result.Outcome = "canceled"
		return result, ctxErr
	}
	if postgres.IsInsufficientPrivilege(err) {
		return result, ErrAccess
	}
	return result, ErrPrune
}

func previewCompleted(ctx context.Context, pool *pgxpool.Pool, scope CompletedScope, cutoff time.Time, data *PruneResult) error {
	return pool.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE state='completed' AND finalized_at < $3),
			extract(epoch FROM $3::timestamptz - min(finalized_at) FILTER (WHERE state='completed' AND finalized_at < $3))::float8,
			count(*) FILTER (WHERE state <> 'completed'),
			count(*) FILTER (WHERE state='completed' AND finalized_at >= $3)
			FROM app.river_job WHERE queue=$1 AND kind=$2`, scope.Queue, scope.Kind, cutoff).
		Scan(&data.EligibleCount, &data.OldestEligibleSeconds, &data.NonCompletedCount, &data.NotDueCount)
}

func deleteCompleted(ctx context.Context, pool *pgxpool.Pool, scope CompletedScope, cutoff time.Time, batchSize int) (int, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return 0, err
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
		return 0, err
	}
	return count, nil
}
