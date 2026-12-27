package cleanup

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
)

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccess(ctx, pool, `SELECT EXISTS (SELECT FROM pg_catalog.pg_trigger
 WHERE tgrelid='app.attachment_upload'::regclass AND tgname='upload_transition' AND tgenabled='O')
 AND to_regclass('app.cleanup_due') IS NOT NULL
 AND NOT has_table_privilege('app.attachment_upload','DELETE,TRUNCATE,TRIGGER,MAINTAIN')
 AND NOT has_any_column_privilege('app.attachment_upload','INSERT,REFERENCES')
 AND (SELECT count(*) FILTER (WHERE attname IN ('state','upload_id','expires_at','next_cleanup_at','object_key'))=5
 AND bool_and(has_column_privilege(attrelid,attnum,'UPDATE') = (attname IN ('state','next_cleanup_at'))
 AND has_column_privilege(attrelid,attnum,'SELECT') = (attname IN ('state','upload_id','expires_at','next_cleanup_at','object_key')))
 FROM pg_catalog.pg_attribute WHERE attrelid='app.attachment_upload'::regclass AND attnum>0 AND NOT attisdropped)`)
}
