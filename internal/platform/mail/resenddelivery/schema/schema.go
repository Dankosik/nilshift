// Package schema defines migration verification options for tracked Resend
// delivery and webhook recovery tables.
package schema

import (
	"io/fs"

	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/mail/resenddelivery/internal/privileges"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

// AppProducer returns migration options extending mailmigrate.AppProducer with
// webhook recovery verification and least-privilege checks on
// app.resend_attempts, app.resend_bindings, and app.mail_delivered.
func AppProducer(owner string, base, mail migrate.Input, snapshots fs.FS) migrate.Options {
	plan := mailmigrate.AppProducer(owner, base, mail)
	plan.Extra = append(plan.Extra, migrate.Input{FS: snapshots, VerifySQL: schema.VerifyRecoverySQL})
	return plan.WithChecks(migrate.Check{Name: "resend", Requires: "app", SQL: verifySQL})
}

const verifySQL = migrate.RuntimeRolesSQL + `
SELECT bool_or(worker) AND bool_or(NOT worker)
    AND (WITH rights AS (SELECT (current_database() || '_worker')::regrole AS login)
        SELECT count(*) = 3 FROM pg_catalog.pg_class c
        WHERE c.oid IN ('app.resend_attempts'::regclass, 'app.resend_bindings'::regclass, 'app.mail_delivered'::regclass)
            AND ` + tablecheck.RestrictedSQL + `)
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
