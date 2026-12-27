package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
)

func ClearProcessingTokens(ctx context.Context, pool *pgxpool.Pool, limit int) (int64, error) {
	if pool == nil || limit <= 0 {
		return 0, jobs.ErrRegistry
	}
	tag, err := pool.Exec(ctx, `WITH batch AS (
    SELECT payment_id FROM app.payments
    WHERE status='processing' AND payment_token IS NOT NULL
    ORDER BY created_at, payment_id LIMIT $1 FOR UPDATE SKIP LOCKED
 )
 UPDATE app.payments SET payment_token=NULL FROM batch
 WHERE payments.payment_id=batch.payment_id`, limit)
	return tag.RowsAffected(), err
}
