// Package exportmigrate defines PostgreSQL schema and least-privilege migration
// verification options for export job tables.
package exportmigrate

import (
	"example.com/backend/internal/platform/exports/internal/schema"
	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

// CommandProducer returns migration options that verify River, app.export_runs
// columns and privileges, and idempotency receipt tables.
func CommandProducer(owner string, base migrate.Input) migrate.Options {
	return AppProducer(owner, base).WithChecks(migrate.Receipts())
}

// AppProducer returns migration options that verify River and app.export_runs
// schema, constraints, indexes, and producer/worker column privileges.
func AppProducer(owner string, base migrate.Input) migrate.Options {
	return jobsmigrate.AppProducer(owner, base).WithChecks(migrate.Check{Name: "exports", Requires: "app", SQL: verifyRuns})
}

const verifyRuns = migrate.RuntimeRolesSQL + `
SELECT bool_or(worker) AND bool_or(NOT worker) AND bool_and(scoped
 AND NOT has_table_privilege(login,attrelid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
 AND NOT has_column_privilege(login,attrelid,attnum,'REFERENCES')
 AND has_column_privilege(login,attrelid,attnum,'SELECT')
 AND has_column_privilege(login,attrelid,attnum,'INSERT') = (NOT worker AND attname IN (
    ` + schema.ProducerInsertColumns + `))
 AND has_column_privilege(login,attrelid,attnum,'UPDATE') = (worker AND attname IN (
    ` + schema.WorkerUpdateColumns + `)))
 AND EXISTS (SELECT FROM pg_class c WHERE c.oid='app.export_runs'::regclass AND ` + tablecheck.RestrictedSQL + `)
 AND EXISTS (SELECT FROM pg_constraint WHERE conrelid='app.export_runs'::regclass
    AND contype='p' AND NOT condeferrable AND convalidated AND pg_get_constraintdef(oid)='PRIMARY KEY (export_id)')
 AND EXISTS (SELECT FROM pg_constraint WHERE conrelid='app.export_runs'::regclass
    AND contype='u' AND NOT condeferrable AND convalidated AND pg_get_constraintdef(oid)='UNIQUE (river_job_id)')
 AND (SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = ARRAY[
    'export_id uuid','tenant_id uuid','user_id uuid','intent_version bigint','input jsonb','river_job_id bigint',
    'status text','created_at timestamp with time zone',
    'snapshot_at timestamp with time zone','finalized_at timestamp with time zone','expires_at timestamp with time zone',
    'result_bytes bytea','size_bytes bigint','cleaned_at timestamp with time zone','failure_code text']
    AND bool_and(attnotnull = (attname IN ('export_id','tenant_id','user_id','intent_version',
        'input','river_job_id','status','created_at'))
        AND (NOT attnotnull OR ` + migrate.ValidatedNotNullSQL + `)
        AND pg_get_expr(adbin,adrelid) IS NOT DISTINCT FROM CASE attname
            WHEN 'status' THEN $$'pending'::text$$
            WHEN 'created_at' THEN 'clock_timestamp()'
        END)
    FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid=attrelid AND adnum=attnum
    WHERE attrelid='app.export_runs'::regclass AND attnum>0 AND NOT attisdropped)
 AND to_regclass('app.export_runs_pending_idx') IS NOT NULL
 AND to_regclass('app.export_runs_cleanup_idx') IS NOT NULL
FROM rights CROSS JOIN pg_attribute
WHERE attrelid='app.export_runs'::regclass AND attnum>0 AND NOT attisdropped`
