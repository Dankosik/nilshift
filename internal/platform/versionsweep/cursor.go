package versionsweep

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/versionsweep/schema"
)

type Cursor uint8

const (
	Standard Cursor = iota
	Attachments
)

func (c Cursor) table() string {
	switch c {
	case Standard:
		return schema.StandardTable
	case Attachments:
		return schema.AttachmentTable
	default:
		return ""
	}
}

func (w *Reconciler) loadCursor(ctx context.Context, lastComplete **time.Time) (int64, s3store.Version, error) {
	var revision int64
	var pos s3store.Version
	err := w.pool.QueryRow(ctx, `SELECT revision,
 COALESCE(CASE WHEN deleting=$1 THEN key_marker END,''),
 COALESCE(CASE WHEN deleting=$1 THEN version_marker END,''),
 CASE WHEN deleting=$1 THEN completed_at END
 FROM `+w.policy.Cursor.table()+` WHERE singleton`, w.prepared.deleting).Scan(&revision, &pos.Key, &pos.VersionID, lastComplete)
	return revision, pos, err
}

func (w *Reconciler) saveCursor(ctx context.Context, revision int64, step pageStep, lastComplete **time.Time) error {
	var key, id *string
	if !step.complete && step.after.Key != "" {
		key, id = &step.after.Key, &step.after.VersionID
	}
	write, stop := context.WithTimeout(ctx, dbTime)
	defer stop()
	return w.pool.QueryRow(write, `UPDATE `+w.policy.Cursor.table()+` SET revision=revision+1,
 key_marker=$2,version_marker=$3,deleting=$4,
 completed_at=CASE WHEN $5 THEN clock_timestamp() WHEN deleting=$4 THEN completed_at END
 WHERE singleton AND revision=$1 RETURNING completed_at`, revision, key, id, w.prepared.deleting, step.complete).Scan(lastComplete)
}

func (c Cursor) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	table := c.table()
	if table == "" {
		return jobs.ErrConfig
	}
	return jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege($1::regclass,'SELECT')
 AND NOT has_any_column_privilege($1::regclass,'INSERT,REFERENCES')
 AND NOT has_table_privilege($1::regclass,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
 AND (SELECT count(*)=6 AND bool_and(has_column_privilege(attrelid,attnum,'UPDATE') =
 (attname IN ('revision','key_marker','version_marker','deleting','completed_at')))
 FROM pg_catalog.pg_attribute WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped)
 AND EXISTS (SELECT FROM `+table+` WHERE singleton AND revision>=0 AND (key_marker IS NULL)=(version_marker IS NULL)
 AND deleting IS NOT NULL AND isfinite(COALESCE(completed_at,now())))`, table)
}
