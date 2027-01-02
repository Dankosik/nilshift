package jobs

import (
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
	// ErrPruneConfig identifies invalid scope, cutoff, deadline, or batch-size
	// arguments passed to completed-job cleanup.
	ErrPruneConfig = errors.New("job_prune_invalid")
	// ErrPrune identifies a database failure while previewing or deleting
	// retained completed jobs.
	ErrPrune = errors.New("job_prune_failed")
)

// CompletedScope identifies the single (Queue, Kind) pair targeted by
// [PreviewCompleted] and [PruneCompleted].
type CompletedScope struct {
	Queue string
	Kind  string
}

// CompletedScopeFor derives a [CompletedScope] from a routed job argument type.
func CompletedScopeFor[T RoutedArgs]() CompletedScope {
	var args T
	return CompletedScope{Queue: args.InsertOpts().Queue, Kind: args.Kind()}
}

// PrunePreview summarizes the rows in one [CompletedScope] relative to a
// finalization cutoff without deleting any data.
type PrunePreview struct {
	// EligibleCount is the number of completed rows finalized before the cutoff.
	EligibleCount int64
	// OldestEligibleSeconds is the age in seconds of the oldest eligible row
	// before the cutoff, or nil when EligibleCount is zero.
	OldestEligibleSeconds *float64
	// NonCompletedCount is the number of rows in any non-completed state (never
	// deleted by completed-job cleanup).
	NonCompletedCount int64
	// NotDueCount is the number of completed rows finalized at or after the
	// cutoff.
	NotDueCount int64
}

const maxPruneBatchSize = 10_000

func (scope CompletedScope) validateScope() error {
	if strings.TrimSpace(scope.Queue) == "" || strings.TrimSpace(scope.Kind) == "" {
		return fmt.Errorf("%w: queue and kind required", ErrPruneConfig)
	}
	return nil
}

func pruneCutoff(cutoff time.Time) (time.Time, error) {
	cutoff = cutoff.Truncate(time.Microsecond)
	if cutoff.IsZero() || !cutoff.Before(time.Now()) {
		return time.Time{}, fmt.Errorf("%w: past finalization cutoff required", ErrPruneConfig)
	}
	return cutoff, nil
}

func validatePruneBatchSize(batchSize int) error {
	if batchSize < 1 || batchSize > maxPruneBatchSize {
		return fmt.Errorf("%w: batch size must be between 1 and %d", ErrPruneConfig, maxPruneBatchSize)
	}
	return nil
}

func (scope CompletedScope) validateInputs(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time) (time.Time, error) {
	if _, bounded := ctx.Deadline(); !bounded {
		return time.Time{}, fmt.Errorf("%w: deadline required", ErrPruneConfig)
	}
	if pool == nil {
		return time.Time{}, fmt.Errorf("%w: pool required", ErrPruneConfig)
	}
	if err := scope.validateScope(); err != nil {
		return time.Time{}, err
	}
	return pruneCutoff(cutoff)
}

func pruneError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		return postgres.ErrCommitUnknown
	case ctx.Err() != nil:
		return ctx.Err()
	case postgres.IsInsufficientPrivilege(err):
		return ErrAccess
	default:
		return ErrPrune
	}
}

// PreviewCompleted counts eligible, non-completed, and not-due rows for scope
// against a past finalization cutoff (truncated to microseconds). Callers must
// supply a bounded ctx deadline and non-nil pool.
func PreviewCompleted(ctx context.Context, pool *pgxpool.Pool, scope CompletedScope, cutoff time.Time) (PrunePreview, error) {
	cutoff, err := scope.validateInputs(ctx, pool, cutoff)
	if err != nil {
		return PrunePreview{}, err
	}
	if err := ctx.Err(); err != nil {
		return PrunePreview{}, err
	}
	var data PrunePreview
	err = pool.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE state='completed' AND finalized_at < $3),
			extract(epoch FROM $3::timestamptz - min(finalized_at) FILTER (WHERE state='completed' AND finalized_at < $3))::float8,
			count(*) FILTER (WHERE state <> 'completed'),
			count(*) FILTER (WHERE state='completed' AND finalized_at >= $3)
			FROM app.river_job WHERE queue=$1 AND kind=$2`, scope.Queue, scope.Kind, cutoff).
		Scan(&data.EligibleCount, &data.OldestEligibleSeconds, &data.NonCompletedCount, &data.NotDueCount)
	if err != nil {
		return PrunePreview{}, pruneError(ctx, err)
	}
	return data, nil
}

// PruneCompleted deletes up to batchSize (1..10000) completed rows matching
// scope with finalized_at strictly before cutoff inside a single transaction
// and returns the deleted count. Callers must supply a bounded ctx deadline,
// non-nil pool, and past cutoff; [postgres.ErrCommitUnknown] and [ErrAccess]
// are preserved on failure.
func PruneCompleted(ctx context.Context, pool *pgxpool.Pool, scope CompletedScope, cutoff time.Time, batchSize int) (int, error) {
	cutoff, err := scope.validateInputs(ctx, pool, cutoff)
	if err != nil {
		return 0, err
	}
	if err := validatePruneBatchSize(batchSize); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return 0, ErrPrune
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
		return 0, pruneError(ctx, err)
	}
	return count, nil
}
