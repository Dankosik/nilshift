package mailmigrate

import (
	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/mail/internal/privileges"
	"example.com/backend/internal/platform/postgres/migrate"
)

const (
	// VerifyMailDeliveryOnlySQL verifies least-privilege worker SELECT/UPDATE access on app.mail_deliveries with no runtime INSERT grants.
	VerifyMailDeliveryOnlySQL = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, false))" + mailRights
	// VerifyMailWithAppEnqueueSQL verifies app INSERT grants and worker SELECT/UPDATE grants on app.mail_deliveries.
	VerifyMailWithAppEnqueueSQL = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (true, false))" + mailRights
	// VerifyMailWithWorkerEnqueueSQL verifies worker INSERT/SELECT/UPDATE grants with no app grants on app.mail_deliveries.
	VerifyMailWithWorkerEnqueueSQL = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, true))" + mailRights
	// VerifyMailWithAppAndWorkerEnqueueSQL verifies both app and worker INSERT grants plus worker SELECT/UPDATE grants on app.mail_deliveries.
	VerifyMailWithAppAndWorkerEnqueueSQL = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (true, true))" + mailRights
)

const mailRights = `
SELECT bool_or(worker) AND bool_or(NOT app_enqueue OR NOT worker)
    AND EXISTS (SELECT FROM pg_catalog.pg_class c WHERE c.oid='app.mail_deliveries'::regclass
        AND ` + tablecheck.RestrictedSQL + `)
    AND bool_and(scoped
    AND has_table_privilege(login, attrelid, 'SELECT') = worker
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') =
        (CASE WHEN worker THEN worker_enqueue ELSE app_enqueue END AND attname IN (` + privileges.DeliveryInsertColumns + `))
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') =
        (worker AND attname IN (` + privileges.DeliveryUpdateColumns + `)))
FROM rights CROSS JOIN producers CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid = 'app.mail_deliveries'::regclass AND attnum > 0 AND NOT attisdropped`
