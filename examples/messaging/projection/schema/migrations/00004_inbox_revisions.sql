-- +goose Up
CREATE VIEW app.inbox_revisions WITH (security_invoker = true) AS
SELECT c.logical_consumer, c.event_id, c.entity, c.revision, c.delivery, c.status, c.received_at,
       c.revision = 1 OR EXISTS (
           SELECT FROM app.projection p
           WHERE p.logical_consumer = c.logical_consumer AND p.entity = c.entity
             AND p.revision >= c.revision - 1
       ) AS ready
FROM app.projection_changes c;

GRANT SELECT, INSERT (logical_consumer, event_id, entity, revision, delivery), UPDATE (status)
    ON app.inbox_revisions TO projection_worker;
