-- Read each view with SELECT * FROM diagnostics.<name>.
-- View owner needs SELECT on these app columns:
--   river_leader(leader_id, expires_at)
--   river_job(id, queue, kind, state, attempt, max_attempts,
--     scheduled_at, attempted_at, finalized_at, metadata)
CREATE OR REPLACE VIEW diagnostics.river_leader WITH (security_barrier = true) AS
SELECT
    coalesce(bool_or(l.expires_at > now()), false) AS leader_present,
    max(l.expires_at) AS leader_expires_at
FROM app.river_leader AS l;

CREATE OR REPLACE VIEW diagnostics.river_maintenance WITH (security_barrier = true) AS
WITH policy AS (
    SELECT
        CASE
            WHEN min(ns) <> max(ns) THEN 'conflict'
            WHEN count(ns) <> count(*) THEN 'unknown'
            WHEN min(ns) = -1 THEN 'hold'
            WHEN min(ns) > 0 THEN 'cleanup'
            ELSE 'unknown'
        END AS mode,
        min(ns) AS retention_ns
    FROM unnest(nullif(current_setting('app.river_candidate_retention_ns', true), '')::bigint[]) AS candidate(ns)
)
SELECT
    (SELECT leader_id FROM app.river_leader WHERE expires_at > statement_timestamp()) AS leader_id,
    mode,
    mode IN ('conflict', 'unknown') AS stop_cleanup,
    CASE WHEN mode = 'cleanup' THEN retention_ns * 0.000000001 END AS retention_seconds
FROM policy;

CREATE OR REPLACE VIEW diagnostics.river_completed WITH (security_barrier = true) AS
WITH history AS (
    SELECT queue, kind, extract(epoch FROM statement_timestamp() - finalized_at) AS age_seconds
    FROM app.river_job
    WHERE state = 'completed'
)
SELECT
    queue,
    kind,
    mode,
    count(*) AS completed_count,
    max(age_seconds) AS oldest_completed_seconds,
    CASE mode WHEN 'hold' THEN count(*) WHEN 'cleanup' THEN 0 END AS held_count,
    CASE mode WHEN 'hold' THEN 0 WHEN 'cleanup' THEN count(*) FILTER (WHERE age_seconds <= retention_seconds) END AS not_due_count,
    CASE mode WHEN 'hold' THEN 0 WHEN 'cleanup' THEN count(*) FILTER (WHERE age_seconds > retention_seconds) END AS eligible_count,
    max(age_seconds) FILTER (WHERE age_seconds > retention_seconds) - retention_seconds AS oldest_eligible_seconds
FROM history CROSS JOIN diagnostics.river_maintenance
GROUP BY queue, kind, mode, retention_seconds;

CREATE OR REPLACE VIEW diagnostics.river_backlog WITH (security_barrier = true) AS
SELECT
    j.queue,
    j.kind,
    j.state::text AS job_state,
    count(*) AS job_count,
    max(now() - j.scheduled_at) FILTER (
        WHERE j.state IN ('available', 'retryable', 'scheduled') AND j.scheduled_at <= now()
    ) AS oldest_due,
    max(now() - j.attempted_at) FILTER (WHERE j.state = 'running') AS longest_running
FROM app.river_job AS j
WHERE j.state <> 'completed'
GROUP BY j.queue, j.kind, j.state
ORDER BY j.queue, j.kind, j.state;

CREATE OR REPLACE VIEW diagnostics.river_jobs WITH (security_barrier = true) AS
SELECT
    j.id AS job_id,
    j.queue,
    j.kind,
    j.state::text AS job_state,
    j.attempt,
    j.max_attempts,
    j.scheduled_at,
    j.attempted_at,
    j.finalized_at,
    CASE WHEN j.metadata ->> 'op_ref' ~ '^[0-9a-f]{16}$' THEN j.metadata ->> 'op_ref' END AS op_ref
FROM app.river_job AS j
WHERE j.state <> 'completed'
ORDER BY j.scheduled_at ASC, j.id ASC;
