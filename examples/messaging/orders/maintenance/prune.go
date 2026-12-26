package maintenance

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
)

func PruneDraftChecks(ctx context.Context, pool *pgxpool.Pool, options jobs.PruneOptions) (jobs.PruneResult, error) {
	return jobs.PruneCompleted(ctx, pool, jobs.CompletedScope{
		Queue: river.QueueDefault,
		Kind:  expiry.DraftExpiryCheck{}.Kind(),
	}, options)
}
