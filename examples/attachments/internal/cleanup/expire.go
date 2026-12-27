package cleanup

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/versionsweep"
)

func Expire(ctx context.Context, tx pgx.Tx, limit int) (versionsweep.Expiry, error) {
	tag, err := tx.Exec(ctx, `WITH due AS (
 SELECT upload_id FROM app.attachment_upload
 WHERE state IN ('open','verified') AND expires_at <= clock_timestamp()
 ORDER BY expires_at,upload_id LIMIT $1 FOR UPDATE SKIP LOCKED
 )
 UPDATE app.attachment_upload u SET state='expired' FROM due
 WHERE u.upload_id=due.upload_id AND u.state IN ('open','verified') AND u.expires_at <= clock_timestamp()`, limit)
	if err != nil {
		return versionsweep.Expiry{}, err
	}
	result := versionsweep.Expiry{Expired: tag.RowsAffected()}
	err = tx.QueryRow(ctx, `SELECT COALESCE((SELECT extract(epoch FROM clock_timestamp()-expires_at)
 FROM app.attachment_upload WHERE state IN ('open','verified') AND expires_at <= clock_timestamp()
 ORDER BY expires_at LIMIT 1),0)::float8`).Scan(&result.OldestDueSeconds)
	return result, err
}
