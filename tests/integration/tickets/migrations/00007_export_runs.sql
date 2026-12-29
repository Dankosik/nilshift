-- +goose Up
CREATE VIEW app.export_runs WITH (security_invoker = true) AS
SELECT export_id, tenant_id, user_id, intent_version,
       jsonb_build_object('lifetime_us', 86400000000,
                          'filter', jsonb_build_object('format', format, 'status', filter_status)) AS input,
       river_job_id, status, generation, lease_until, created_at, snapshot_at, finalized_at,
       expires_at, result_bytes, size_bytes, cleaned_at, failure_code
FROM app.ticket_exports;

GRANT SELECT, UPDATE (status, generation, lease_until, snapshot_at, finalized_at, expires_at,
    result_bytes, size_bytes, cleaned_at, failure_code) ON app.export_runs TO tickets_worker;
