package mailmigrate

import "example.com/backend/internal/platform/postgres/migrate"

const (
	VerifyMailDeliveryOnlySQL            = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, false))" + mailRights
	VerifyMailWithAppEnqueueSQL          = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (true, false))" + mailRights
	VerifyMailWithWorkerEnqueueSQL       = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, true))" + mailRights
	VerifyMailWithAppAndWorkerEnqueueSQL = migrate.RuntimeRolesSQL + ", producers(app_enqueue, worker_enqueue) AS (VALUES (true, true))" + mailRights
)

const mailRights = `
, required(name, typ, mandatory) AS (VALUES
    ('delivery_id','uuid',true), ('delivery_key','text',true),
    ('source_kind','text',true), ('source_id','uuid',true),
    ('template_name','text',true), ('template_version','bigint',true),
    ('send_by','timestamp with time zone',true), ('status','text',true),
    ('provider_name','text',false), ('provider_message_id','text',false),
    ('attempt_count','bigint',true), ('last_error_code','text',false),
    ('river_job_id','bigint',false), ('created_at','timestamp with time zone',true),
    ('finalized_at','timestamp with time zone',false)
)
SELECT NOT EXISTS (
    SELECT FROM required r
    LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid='app.mail_deliveries'::regclass
        AND a.attname=r.name AND NOT a.attisdropped
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid=a.attrelid AND adnum=a.attnum
    WHERE a.atttypid IS DISTINCT FROM r.typ::regtype OR a.attnotnull <> r.mandatory
        OR (r.name='send_by' AND a.atttypmod NOT IN (-1, 6))
        OR (r.name='status' AND pg_get_expr(adbin,adrelid) IS DISTINCT FROM $$'pending'::text$$)
        OR (r.name='attempt_count' AND pg_get_expr(adbin,adrelid) IS DISTINCT FROM '0')
        OR (r.name='created_at' AND adbin IS NULL))
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid='app.mail_deliveries'::regclass AND contype='p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid)='PRIMARY KEY (delivery_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid='app.mail_deliveries'::regclass AND contype='u' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid)='UNIQUE (delivery_key)')
AND bool_or(worker) AND bool_or(NOT app_enqueue OR NOT worker) AND bool_and(scoped
    AND (NOT attnotnull OR atthasdef OR attidentity<>'' OR attname IN (SELECT name FROM required))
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
