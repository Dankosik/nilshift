package cleanup

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/files/filecleanup"
)

func Expire(ctx context.Context, tx pgx.Tx, limit int) (filecleanup.Expiry, error) {
	tag, err := tx.Exec(ctx, `WITH due AS (
 SELECT upload_id FROM app.attachment_upload
 WHERE state IN ('open','verified') AND expires_at <= clock_timestamp()
 ORDER BY expires_at,upload_id LIMIT $1 FOR UPDATE SKIP LOCKED
 )
 UPDATE app.attachment_upload u SET state='expired' FROM due
 WHERE u.upload_id=due.upload_id AND u.state IN ('open','verified') AND u.expires_at <= clock_timestamp()`, limit)
	if err != nil {
		return filecleanup.Expiry{}, err
	}
	result := filecleanup.Expiry{Expired: tag.RowsAffected()}
	err = tx.QueryRow(ctx, `SELECT greatest(0,extract(epoch FROM statement_timestamp()-least(
 (SELECT min(expires_at) FROM app.attachment_upload WHERE state IN ('open','verified')),
 (SELECT min(next_cleanup_at) FROM app.attachment_upload WHERE state='expired')
 )))::float8`).Scan(&result.OldestDueSeconds)
	return result, err
}
