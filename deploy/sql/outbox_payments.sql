-- Retained Payments publications requiring attention. A pruned job has no row here.
-- Read with SELECT * FROM diagnostics.outbox_payments.
-- View owner needs SELECT on these app columns:
--   settlement_mode(mode)
--   payment_facts(event_id)
--   river_job(id, queue, kind, state, attempt, max_attempts, created_at,
--     scheduled_at, attempted_at, finalized_at, args, metadata)
CREATE OR REPLACE VIEW diagnostics.outbox_payments_coverage WITH (security_barrier = true) AS
WITH profile AS (
    SELECT
        mode,
        CASE WHEN mode IN ('local', 'events') AND mode = current_setting('app.payments_fact_history_mode', true)
            THEN mode END AS history_mode
    FROM (SELECT (SELECT mode FROM app.settlement_mode) AS mode) AS current_profile
), publications AS (
    SELECT DISTINCT args ->> 'event_id' AS event_id
    FROM app.river_job
    WHERE queue = 'publish' AND kind = 'publish_event_v1' AND args ->> 'destination' = 'PAYMENTS'
)
SELECT
    CASE p.history_mode WHEN 'events' THEN 'event_only' WHEN 'local' THEN 'not_required' ELSE 'unknown' END AS coverage,
    coalesce(p.history_mode, 'unknown') AS historical_coverage,
    CASE WHEN p.history_mode IS NOT NULL THEN count(f.event_id) END AS expected_count,
    CASE WHEN p.history_mode IS NOT NULL THEN count(f.event_id) FILTER (WHERE j.event_id IS NULL) END AS missing_count,
    p.mode AS settlement_mode
FROM profile AS p
LEFT JOIN app.payment_facts AS f ON p.history_mode = 'events'
LEFT JOIN publications AS j ON j.event_id = f.event_id::text
GROUP BY p.mode, p.history_mode;

CREATE OR REPLACE VIEW diagnostics.outbox_payments WITH (security_barrier = true) AS
SELECT
    j.id AS job_id,
    CASE WHEN pg_input_is_valid(j.args ->> 'event_id', 'pg_catalog.uuid') THEN (j.args ->> 'event_id')::uuid END AS event_id,
    j.state::text AS job_state,
    j.attempt,
    j.max_attempts,
    j.created_at,
    j.scheduled_at,
    j.attempted_at,
    j.finalized_at,
    CASE WHEN j.metadata ->> 'op_ref' ~ '^[0-9a-f]{16}$' THEN j.metadata ->> 'op_ref' END AS op_ref,
    CASE WHEN j.metadata -> 'publication' ->> 'stream' = 'PAYMENTS' THEN 'PAYMENTS' END AS published_stream,
    CASE WHEN j.metadata -> 'publication' ->> 'sequence' ~ '^[1-9][0-9]{0,19}$'
        THEN j.metadata -> 'publication' ->> 'sequence' END AS published_sequence,
    CASE WHEN jsonb_typeof(j.metadata -> 'publication' -> 'duplicate') = 'boolean'
        THEN j.metadata -> 'publication' ->> 'duplicate' END AS published_duplicate
FROM app.river_job AS j
WHERE
    j.queue = 'publish'
    AND j.kind = 'publish_event_v1'
    AND j.args ->> 'destination' = 'PAYMENTS'
    AND (
        j.state <> 'completed'
        OR j.metadata -> 'publication' ->> 'stream' IS DISTINCT FROM 'PAYMENTS'
        OR coalesce(j.metadata -> 'publication' ->> 'sequence', '') !~ '^[1-9][0-9]{0,19}$'
    )
ORDER BY j.created_at, j.id;
