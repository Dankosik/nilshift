-- +goose Up
CREATE TABLE app.inbox_history (
    logical_consumer text NOT NULL CHECK (logical_consumer <> ''),
    event_id uuid NOT NULL,
    entity text NOT NULL CHECK (entity <> ''),
    revision bigint NOT NULL CHECK (revision > 0),
    delivery jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'applied', 'conflict')),
    continuation_id uuid UNIQUE,
    publication_job_id bigint UNIQUE,
    publication_binding bytea CHECK (octet_length(publication_binding) = 32),
    PRIMARY KEY (logical_consumer, event_id),
    UNIQUE (logical_consumer, entity, revision),
    CHECK ((status = 'applied') = (continuation_id IS NOT NULL)),
    CHECK ((status = 'applied') = (publication_job_id IS NOT NULL)),
    CHECK ((status = 'applied') = (publication_binding IS NOT NULL))
);

CREATE INDEX inbox_pending ON app.inbox_history (logical_consumer, received_at, event_id)
    WHERE status='pending';

CREATE VIEW app.inbox_revisions WITH (security_invoker = true) AS
SELECT c.logical_consumer, c.event_id, c.entity, c.revision, c.delivery, c.status, c.received_at,
       c.revision = 1 OR EXISTS (
           SELECT FROM app.inbox_positions p
           WHERE p.logical_consumer = c.logical_consumer AND p.entity = c.entity
             AND p.revision >= c.revision - 1
       ) AS ready, c.continuation_id, c.publication_job_id, c.publication_binding
FROM app.inbox_history c;

-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('GRANT SELECT, INSERT (logical_consumer, event_id, entity, revision, delivery),
                    UPDATE (status, continuation_id, publication_job_id, publication_binding)
                    ON app.inbox_history, app.inbox_revisions TO %I', current_database() || '_worker');
END $$;
-- +goose StatementEnd
