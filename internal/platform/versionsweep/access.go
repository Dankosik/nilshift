package versionsweep

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
)

type Cursor uint8

const (
	Standard Cursor = iota
	Attachments
)

func (c Cursor) table() string {
	switch c {
	case Standard:
		return "app.version_scan"
	case Attachments:
		return "app.attachment_scan"
	default:
		return ""
	}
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
