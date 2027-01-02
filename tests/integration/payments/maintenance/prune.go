package maintenance

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/payments/job"
)

func ReconciliationChecks() jobs.CompletedScope {
	return jobs.CompletedScopeFor[payenqueue.ReconcileArgs]()
}

func PreviewReconciliationChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time) (jobs.PrunePreview, error) {
	return jobs.PreviewCompleted(ctx, pool, ReconciliationChecks(), cutoff)
}

func PruneReconciliationChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time, batchSize int) (int, error) {
	return jobs.PruneCompleted(ctx, pool, ReconciliationChecks(), cutoff, batchSize)
}
