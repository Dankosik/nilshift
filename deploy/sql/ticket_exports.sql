CREATE OR REPLACE VIEW diagnostics.ticket_exports WITH (security_barrier = true) AS
SELECT
    river_job_id,
    status,
    failure_code,
    generation,
    job_state,
    attempt,
    max_attempts,
    status = 'pending' AND job_state NOT IN ('available', 'running', 'scheduled', 'retryable') AS job_conflict,
    coalesce(lease_until > now(), false) AS lease_live,
    CASE WHEN lease_until <= now() THEN now() - lease_until END AS lease_overdue,
    CASE WHEN status = 'pending' THEN now() - created_at END AS pending_for,
    CASE WHEN job_state = 'running' THEN now() - attempted_at END AS attempt_age,
    CASE WHEN stored AND expires_at <= now() THEN now() - expires_at END AS cleanup_overdue,
    status = 'succeeded' AND NOT stored AND expires_at > now() AS premature_loss
FROM (
    SELECT
        e.river_job_id,
        e.status,
        e.failure_code,
        e.created_at,
        e.generation,
        e.lease_until,
        e.expires_at,
        e.result_bytes IS NOT NULL AS stored,
        j.attempt,
        j.max_attempts,
        j.attempted_at,
        CASE
            WHEN j.id IS NULL THEN 'missing'
            WHEN j.kind <> 'tickets_generate_export' OR j.queue <> 'ticket_exports'
                OR j.args <> jsonb_build_object('export_id', e.export_id) THEN 'mismatch'
            ELSE j.state::text
        END AS job_state
    FROM app.ticket_exports AS e
    LEFT JOIN app.river_job AS j ON j.id = e.river_job_id
) AS facts;
