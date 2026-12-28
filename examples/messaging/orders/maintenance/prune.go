package maintenance

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
)

func DraftChecks() jobs.CompletedScope {
	return jobs.CompletedScopeFor[expiry.DraftExpiryCheck]()
}

func PreviewDraftChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time) (jobs.PrunePreview, error) {
	return jobs.PreviewCompleted(ctx, pool, DraftChecks(), cutoff)
}

func PruneDraftChecks(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time, batchSize int) (int, error) {
	return jobs.PruneCompleted(ctx, pool, DraftChecks(), cutoff, batchSize)
}
