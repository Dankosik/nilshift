CREATE OR REPLACE VIEW diagnostics.outbox_projection_coverage WITH (security_barrier = true) AS
SELECT
    'job_event'::text AS coverage,
    count(*) AS expected_count,
    count(*) FILTER (WHERE j.id IS NULL) AS missing_count
FROM app.projection_changes AS c
LEFT JOIN app.river_job AS j
    ON j.id = c.publication_job_id AND j.queue = 'publish' AND j.kind = 'publish_event_v1'
    AND j.args ->> 'destination' = 'PROJECTIONS' AND j.args ->> 'event_id' = c.continuation_id::text
WHERE c.status = 'applied';
