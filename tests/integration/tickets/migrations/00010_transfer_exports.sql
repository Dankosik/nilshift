-- +goose Up
LOCK TABLE app.ticket_exports IN ACCESS EXCLUSIVE MODE;

ALTER TABLE app.export_runs
    ADD CONSTRAINT ticket_export_member FOREIGN KEY (tenant_id, user_id)
        REFERENCES app.ticket_members (tenant_id, user_id) NOT VALID,
    ADD CONSTRAINT ticket_export_input CHECK (
        intent_version = 1 AND input IN (
            '{"filter":{"format":"csv","status":"open"},"lifetime_us":86400000000}'::jsonb,
            '{"filter":{"format":"csv","status":"closed"},"lifetime_us":86400000000}'::jsonb
        )
    ) NOT VALID;

INSERT INTO app.export_runs (
    export_id, tenant_id, user_id, intent_version, input, river_job_id, status,
    created_at, snapshot_at, finalized_at, expires_at, result_bytes, size_bytes, cleaned_at, failure_code
)
SELECT
    export_id, tenant_id, user_id, intent_version, input, river_job_id, status,
    created_at, snapshot_at, finalized_at, expires_at, result_bytes, size_bytes, cleaned_at, failure_code
FROM app.legacy_ticket_exports;

UPDATE app.river_job SET kind = 'generate_export'
WHERE kind = 'tickets_generate_export' AND queue = 'ticket_exports';

UPDATE app.river_job SET kind = 'reconcile_exports'
WHERE kind = 'tickets_reconcile_exports' AND queue = 'ticket_exports';

-- squawk-ignore ban-drop-view
DROP VIEW app.legacy_ticket_exports;
-- squawk-ignore ban-drop-table
DROP TABLE app.ticket_exports;
