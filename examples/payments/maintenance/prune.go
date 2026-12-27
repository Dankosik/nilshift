package maintenance

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
)

func checks() jobs.CompletedScope {
	return jobs.CompletedScope{Queue: payenqueue.Queue, Kind: payenqueue.ReconcileArgs{}.Kind()}
}

func PreviewReconciliationChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time) (jobs.PrunePreview, error) {
	return jobs.PreviewCompleted(ctx, pool, checks(), cutoff)
}

func PruneReconciliationChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time, batchSize int) (int, error) {
	return jobs.PruneCompleted(ctx, pool, checks(), cutoff, batchSize)
}
