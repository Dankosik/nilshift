package cleanup

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func Expire(ctx context.Context, tx pgx.Tx, limit int) (int64, error) {
	tag, err := tx.Exec(ctx, `WITH due AS (
 SELECT upload_id FROM app.attachment_upload
 WHERE state IN ('open','verified') AND expires_at <= clock_timestamp()
 ORDER BY expires_at,upload_id LIMIT $1 FOR UPDATE SKIP LOCKED
 )
 UPDATE app.attachment_upload u SET state='expired' FROM due
 WHERE u.upload_id=due.upload_id AND u.state IN ('open','verified') AND u.expires_at <= clock_timestamp()`, limit)
	return tag.RowsAffected(), err
}
