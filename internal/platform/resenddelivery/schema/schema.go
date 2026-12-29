package schema

import (
	"io/fs"

	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/resenddelivery/schema/privileges"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

func AppProducer(owner string, base, mail migrate.Input, snapshots fs.FS) migrate.Options {
	plan := mailmigrate.AppProducer(owner, base, mail)
	plan.Extra = append(plan.Extra, migrate.Input{FS: snapshots, VerifySQL: schema.VerifyRecoverySQL})
	plan.Checks = append(plan.Checks, migrate.Check{Name: "resend", Requires: "app", SQL: verifySQL})
	return plan
}

const verifySQL = migrate.RuntimeRolesSQL + `
SELECT bool_or(worker) AND bool_or(NOT worker)
    AND (WITH rights AS (SELECT (current_database() || '_worker')::regrole AS login)
        SELECT count(*) = 3 FROM pg_catalog.pg_class c
        WHERE c.oid IN ('app.resend_attempts'::regclass, 'app.resend_bindings'::regclass, 'app.mail_delivered'::regclass)
            AND ` + postgres.RestrictedTableSQL + `)
    AND EXISTS (
        SELECT FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
        WHERE a.attrelid='app.resend_attempts'::regclass AND a.attname='authorized_at'
            AND a.atttypid='timestamptz'::regtype AND a.attnotnull
            AND ` + migrate.ValidatedNotNullSQL + `
            AND pg_get_expr(d.adbin,d.adrelid)='clock_timestamp()'
    )
    AND bool_or(attrelid = 'app.resend_attempts'::regclass AND attname = 'request_witness')
    AND bool_and(scoped
        AND has_table_privilege(login, attrelid, 'SELECT') = worker
        AND has_table_privilege(login, attrelid, 'INSERT') = (worker AND attrelid <> 'app.resend_attempts'::regclass)
        AND has_column_privilege(login, attrelid, attnum, 'SELECT') = worker
        AND has_column_privilege(login, attrelid, attnum, 'INSERT') =
            (worker AND CASE attrelid
                WHEN 'app.resend_attempts'::regclass THEN attname IN (` + privileges.AttemptInsertColumns + `)
                WHEN 'app.resend_bindings'::regclass THEN attname IN ('delivery_id','source_id','email_id')
                ELSE attname IN ('delivery_id','delivered_at') END)
        AND has_column_privilege(login, attrelid, attnum, 'UPDATE') =
            (worker AND attrelid = 'app.resend_attempts'::regclass AND attname = 'hold_reason')
        AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
        AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN'))
FROM rights CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN (
    'app.resend_attempts'::regclass, 'app.resend_bindings'::regclass, 'app.mail_delivered'::regclass
)
AND attnum > 0 AND NOT attisdropped`
