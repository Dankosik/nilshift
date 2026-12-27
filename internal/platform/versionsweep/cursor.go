package versionsweep

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/versionsweep/schema"
)

type CursorTable uint8

const (
	Standard CursorTable = iota
	Attachments
)

func (c CursorTable) table() string {
	switch c {
	case Standard:
		return schema.StandardTable
	case Attachments:
		return schema.AttachmentTable
	default:
		return ""
	}
}

type checkpoint struct {
	revision    int64
	after       s3store.Version
	completedAt *time.Time
}

func (w *Reconciler) loadCursor(ctx context.Context) (checkpoint, error) {
	var position checkpoint
	err := w.pool.QueryRow(ctx, `SELECT revision,
 COALESCE(CASE WHEN deleting=$1 THEN key_marker END,''),
 COALESCE(CASE WHEN deleting=$1 THEN version_marker END,''),
 CASE WHEN deleting=$1 THEN completed_at END
 FROM `+w.policy.CursorTable.table()+` WHERE singleton`, w.prepared.deleting).
		Scan(&position.revision, &position.after.Key, &position.after.VersionID, &position.completedAt)
	return position, err
}

func (w *Reconciler) saveCursor(ctx context.Context, position checkpoint, step pageStep) (checkpoint, error) {
	var after s3store.Version
	var completed bool
	switch step.action {
	case advance:
		after = step.version
	case relist:
		after = position.after
	case complete:
		completed = true
	}
	var key, id *string
	if after.Key != "" {
		key, id = &after.Key, &after.VersionID
	}
	write, stop := context.WithTimeout(ctx, dbTime)
	defer stop()
	err := w.pool.QueryRow(write, `UPDATE `+w.policy.CursorTable.table()+` SET revision=revision+1,
 key_marker=$2,version_marker=$3,deleting=$4,
 completed_at=CASE WHEN $5 THEN clock_timestamp() WHEN deleting=$4 THEN completed_at END
 WHERE singleton AND revision=$1 RETURNING completed_at`, position.revision, key, id, w.prepared.deleting, completed).
		Scan(&position.completedAt)
	if err == nil {
		position.revision++
		position.after = after
	}
	return position, err
}

func (c CursorTable) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	table := c.table()
	if table == "" {
		return jobs.ErrConfig
	}
	return jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege($1::regclass,'SELECT')
 AND NOT has_any_column_privilege($1::regclass,'INSERT,REFERENCES')
 AND NOT has_table_privilege($1::regclass,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
 AND (SELECT count(*)=`+schema.ColumnCountSQL+` AND bool_and(has_column_privilege(attrelid,attnum,'UPDATE') =
 (attname IN (`+schema.UpdateColumnsSQL+`)))
 FROM pg_catalog.pg_attribute WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped)
 AND EXISTS (SELECT FROM `+table+` WHERE singleton AND revision>=0 AND (key_marker IS NULL)=(version_marker IS NULL)
 AND deleting IS NOT NULL AND isfinite(COALESCE(completed_at,now())))`, table)
}
