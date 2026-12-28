-- +goose Up
-- squawk-ignore ban-drop-constraint
ALTER TABLE app.export_runs DROP CONSTRAINT ticket_export_input;

WITH bindings AS (
    SELECT tenant_id, principal_id, response, idempotency_key, intent, comparison_version, response_version, http_status,
           count(*) OVER (PARTITION BY tenant_id, principal_id, response) AS matches
    FROM app.request_receipt
    WHERE operation = 'tickets.export.start'
)
UPDATE app.export_runs AS e
SET intent_version = 2,
    input = jsonb_build_object(
        'lifetime_us', e.input -> 'lifetime_us', 'filter', b.intent,
        'request', jsonb_build_object('operation', 'tickets.export.start', 'key', b.idempotency_key)
    )
FROM bindings AS b
WHERE e.tenant_id = b.tenant_id AND e.user_id = b.principal_id
    AND b.matches = 1 AND b.comparison_version = 1 AND b.response_version = 1 AND b.http_status = 202
    AND b.response = jsonb_build_object('export_id', e.export_id)
    AND b.intent = jsonb_build_object('format', 'csv', 'filters', jsonb_build_object('status', e.input #>> '{filter,status}'));

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT FROM app.export_runs WHERE intent_version <> 2) THEN
        RAISE EXCEPTION 'unresolved export request binding';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE app.export_runs ADD CONSTRAINT ticket_export_input CHECK (
    intent_version = 2 AND input - 'request' IN (
        '{"filter":{"format":"csv","filters":{"status":"open"}},"lifetime_us":86400000000}'::jsonb,
        '{"filter":{"format":"csv","filters":{"status":"closed"}},"lifetime_us":86400000000}'::jsonb
    )
    AND input #>> '{request,key}' IS NOT NULL
    AND (input #>> '{request,key}')::uuid <> '00000000-0000-0000-0000-000000000000'
    AND input -> 'request' = jsonb_build_object('operation', 'tickets.export.start', 'key', (input #>> '{request,key}')::uuid)
) NOT VALID;
