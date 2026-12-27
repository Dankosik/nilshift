CREATE OR REPLACE VIEW diagnostics.ordered_inbox WITH (security_barrier = true) AS
WITH outstanding AS (
    SELECT c.logical_consumer, c.entity, c.status, c.received_at, c.revision,
           c.revision=1 OR coalesce(p.revision,0)>=c.revision-1 AS ready
    FROM app.projection_changes c LEFT JOIN app.projection p
        ON p.logical_consumer = c.logical_consumer AND p.entity = c.entity
    WHERE c.status IN ('pending','conflict')
)
SELECT logical_consumer, entity, count(*) FILTER (WHERE status='pending') AS pending,
       count(*) FILTER (WHERE status='conflict') AS conflicts,
       count(*) FILTER (WHERE status='pending' AND ready) AS ready,
       min(revision-1) FILTER (WHERE status='pending' AND NOT ready) AS waiting_for,
       min(received_at) AS oldest_received_at,
       statement_timestamp() - min(received_at) AS oldest_age
FROM outstanding
GROUP BY logical_consumer, entity;
