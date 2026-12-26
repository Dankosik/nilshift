package maintenance

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/internal/platform/jobs"
)

func PruneReconciliationChecks(ctx context.Context, pool *pgxpool.Pool, options jobs.PruneOptions) (jobs.PruneResult, error) {
	return jobs.PruneCompleted(ctx, pool, jobs.CompletedScope{
		Queue: payenqueue.Queue,
		Kind:  payenqueue.ReconcileArgs{}.Kind(),
	}, options)
}
