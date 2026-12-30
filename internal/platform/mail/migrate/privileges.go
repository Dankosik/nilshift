package mailmigrate

import (
	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/postgres/migrate"
)

const (
	VerifyMailDeliveryOnlySQL            = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, false))" + mailRights
	VerifyMailWithAppEnqueueSQL          = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (true, false))" + mailRights
	VerifyMailWithWorkerEnqueueSQL       = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, true))" + mailRights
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
        (CASE WHEN worker THEN worker_enqueue ELSE app_enqueue END AND attname IN (
            'delivery_id','delivery_key','source_kind','source_id','template_name','template_version','send_by'))
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') =
        (worker AND attname IN (
            'status','provider_name','provider_message_id','attempt_count','last_error_code','river_job_id','finalized_at')))
FROM rights CROSS JOIN producers CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid = 'app.mail_deliveries'::regclass AND attnum > 0 AND NOT attisdropped`
