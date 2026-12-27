-- +goose Up
CREATE OR REPLACE VIEW app.inbox_revisions WITH (security_invoker = true) AS
SELECT c.logical_consumer, c.event_id, c.entity, c.revision, c.delivery, c.status, c.received_at,
       c.revision = 1 OR EXISTS (
           SELECT FROM app.projection p
           WHERE p.logical_consumer = c.logical_consumer AND p.entity = c.entity
             AND p.revision >= c.revision - 1
       ) AS ready, c.continuation_id, c.publication_job_id, c.publication_binding
FROM app.projection_changes c;

GRANT UPDATE (continuation_id, publication_job_id, publication_binding)
    ON app.inbox_revisions TO projection_worker;
REVOKE INSERT ON app.projection_changes FROM projection_worker;
GRANT INSERT (logical_consumer, event_id, entity, revision, delivery)
    ON app.projection_changes TO projection_worker;
