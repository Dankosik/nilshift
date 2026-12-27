package exportmigrate

import (
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func AppProducer(owner string, base migrate.Input) migrate.Options {
	return migrate.Options{
		Owner: owner, Roles: []string{"app", "worker"}, Base: base, River: jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL, verifyRuns},
	}
}

const verifyRuns = migrate.RuntimeRolesSQL + `
SELECT bool_or(worker) AND bool_or(NOT worker) AND bool_and(scoped
 AND NOT has_table_privilege(login,attrelid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
 AND NOT has_column_privilege(login,attrelid,attnum,'REFERENCES')
 AND has_column_privilege(login,attrelid,attnum,'SELECT')
 AND has_column_privilege(login,attrelid,attnum,'INSERT') = (NOT worker AND attname IN (
    'export_id','tenant_id','user_id','intent_version','input','river_job_id'))
 AND has_column_privilege(login,attrelid,attnum,'UPDATE') = (worker AND attname IN (
    'status','generation','lease_until','snapshot_at','finalized_at','expires_at',
    'result_bytes','size_bytes','cleaned_at','failure_code')))
 AND EXISTS (SELECT FROM pg_constraint WHERE conrelid='app.export_runs'::regclass
    AND contype='p' AND NOT condeferrable AND convalidated AND pg_get_constraintdef(oid)='PRIMARY KEY (export_id)')
 AND EXISTS (SELECT FROM pg_constraint WHERE conrelid='app.export_runs'::regclass
    AND contype='u' AND NOT condeferrable AND convalidated AND pg_get_constraintdef(oid)='UNIQUE (river_job_id)')
 AND (SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = ARRAY[
    'export_id uuid','tenant_id uuid','user_id uuid','intent_version bigint','input jsonb','river_job_id bigint',
    'status text','generation bigint','lease_until timestamp with time zone','created_at timestamp with time zone',
    'snapshot_at timestamp with time zone','finalized_at timestamp with time zone','expires_at timestamp with time zone',
    'result_bytes bytea','size_bytes bigint','cleaned_at timestamp with time zone','failure_code text']
    AND bool_and(attnotnull = (attname IN ('export_id','tenant_id','user_id','intent_version',
        'input','river_job_id','status','generation','created_at'))
        AND pg_get_expr(adbin,adrelid) IS NOT DISTINCT FROM CASE attname
            WHEN 'status' THEN $$'pending'::text$$
            WHEN 'generation' THEN '0'
            WHEN 'created_at' THEN 'clock_timestamp()'
        END)
    FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid=attrelid AND adnum=attnum
    WHERE attrelid='app.export_runs'::regclass AND attnum>0 AND NOT attisdropped)
 AND to_regclass('app.export_runs_pending_idx') IS NOT NULL
 AND to_regclass('app.export_runs_cleanup_idx') IS NOT NULL
FROM rights CROSS JOIN pg_attribute
WHERE attrelid='app.export_runs'::regclass AND attnum>0 AND NOT attisdropped`
