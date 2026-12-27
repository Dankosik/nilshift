package maintenance

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
)

func checks() jobs.CompletedScope {
	return jobs.CompletedScope{Queue: expiry.Queue, Kind: expiry.DraftExpiryCheck{}.Kind()}
}

func PreviewDraftChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time) (jobs.PrunePreview, error) {
	return jobs.PreviewCompleted(ctx, pool, checks(), cutoff)
}

func PruneDraftChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time, batchSize int) (int, error) {
	return jobs.PruneCompleted(ctx, pool, checks(), cutoff, batchSize)
}
