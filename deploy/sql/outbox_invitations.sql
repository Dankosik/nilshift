-- Retained Invitations publications requiring attention. A pruned job has no row here.
-- Read with SELECT * FROM diagnostics.outbox_invitations.
-- View owner needs SELECT on these app columns:
--   river_job(id, queue, kind, state, attempt, max_attempts, created_at,
--     scheduled_at, attempted_at, finalized_at, args, metadata)
CREATE OR REPLACE VIEW diagnostics.outbox_invitations_coverage WITH (security_barrier = true) AS
SELECT 'unknown'::text AS coverage, NULL::bigint AS expected_count, NULL::bigint AS missing_count;

CREATE OR REPLACE VIEW diagnostics.outbox_invitations WITH (security_barrier = true) AS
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
    CASE WHEN j.metadata -> 'publication' ->> 'stream' = 'INVITATIONS' THEN 'INVITATIONS' END AS published_stream,
    CASE WHEN j.metadata -> 'publication' ->> 'sequence' ~ '^[1-9][0-9]{0,19}$'
        THEN j.metadata -> 'publication' ->> 'sequence' END AS published_sequence,
    CASE WHEN jsonb_typeof(j.metadata -> 'publication' -> 'duplicate') = 'boolean'
        THEN j.metadata -> 'publication' ->> 'duplicate' END AS published_duplicate
FROM app.river_job AS j
WHERE
    j.queue = 'publish'
    AND j.kind = 'publish_event_v1'
    AND j.args ->> 'destination' = 'INVITATIONS'
    AND (
        j.state <> 'completed'
        OR j.metadata -> 'publication' ->> 'stream' IS DISTINCT FROM 'INVITATIONS'
        OR coalesce(j.metadata -> 'publication' ->> 'sequence', '') !~ '^[1-9][0-9]{0,19}$'
    )
ORDER BY j.created_at, j.id;
