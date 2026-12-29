package schema

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	observer := postgres.Observer{Pool: pool}
	err := observer.CheckAccess(ctx, "webhook_access", "SELECT "+AccessSQL)
	if postgres.IsRequiredAccessFailure(err) {
		return fmt.Errorf("%w: %w", enqueue.ErrAccess, postgres.ErrTarget)
	}
	return err
}

const (
	guards = `EXISTS (SELECT FROM pg_trigger WHERE tgrelid='app.river_job'::regclass
        AND tgname='webhook_attempt_guard' AND tgenabled IN ('O','A'))
      AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid='app.webhook_events'::regclass
        AND tgname='webhook_event_guard' AND tgenabled IN ('O','A'))`

	grants = `has_table_privilege(login,'app.webhook_events','SELECT')
        AND has_table_privilege(login,'app.webhook_conflicts','SELECT')
        AND NOT has_table_privilege(login,attrelid,'DELETE,TRUNCATE,TRIGGER')
        AND has_column_privilege(login,attrelid,attnum,'INSERT') = (NOT worker AND CASE attrelid
            WHEN 'app.webhook_events'::regclass THEN attname IN (
                'id','source_id','provider_event_id','event_type','body_hash','occurred_at','projection_version','projection')
            ELSE attname IN ('id','receipt_id','reason','event_type','body_hash','projection_version','projection') END)
        AND has_column_privilege(login,attrelid,attnum,'UPDATE') = (attrelid='app.webhook_events'::regclass AND (
            attname IN ('state','blocked_reason') OR
            (worker AND attname IN ('outcome','reference','completed_at')) OR
            (NOT worker AND attname='river_job_id')))`

	columns = ` CROSS JOIN pg_catalog.pg_attribute
        WHERE attrelid IN ('app.webhook_events'::regclass,'app.webhook_conflicts'::regclass)
        AND attnum > 0 AND NOT attisdropped`

	verifyRoles = `SELECT ` + guards + ` AND bool_and(` + grants + `)
        FROM (VALUES ((current_database() || '_worker')::regrole,true),
                     ((current_database() || '`
	roleColumns       = `')::regrole,false)) AS roles(login,worker)` + columns
	appReceiptsDenied = `NOT EXISTS (SELECT FROM (VALUES ('app.webhook_events'::regclass),('app.webhook_conflicts'::regclass)) AS receipts(rel)
        WHERE has_any_column_privilege((current_database() || '_app')::regrole,rel,'SELECT,INSERT,UPDATE,REFERENCES')
           OR has_table_privilege((current_database() || '_app')::regrole,rel,'DELETE,TRUNCATE,TRIGGER,MAINTAIN'))`
	VerifySQL       = verifyRoles + "_app" + roleColumns
	verifyDedicated = verifyRoles + "_webhook" + roleColumns

	AccessSQL = enqueue.InsertAccess + ` AND ` + guards + ` AND (SELECT bool_and(` + grants + `)
        FROM (VALUES (current_user,false)) AS roles(login,worker)` + columns + `)`
	WorkerAccessSQL = guards + ` AND (SELECT bool_and(` + grants + `)
        FROM (VALUES (current_user,true)) AS roles(login,worker)` + columns + `)`
)
