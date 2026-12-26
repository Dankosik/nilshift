-- +goose Up
ALTER TABLE app.ticket_members
    ADD COLUMN can_view boolean NOT NULL DEFAULT false,
    ADD COLUMN can_reassign boolean NOT NULL DEFAULT false,
    ADD COLUMN can_view_history boolean NOT NULL DEFAULT false;

ALTER TABLE app.tickets
    ADD COLUMN assignee_id uuid,
    ADD COLUMN revision bigint NOT NULL DEFAULT 1,
    ADD CONSTRAINT tickets_revision_positive CHECK (revision > 0) NOT VALID,
    ADD CONSTRAINT tickets_assignee_member FOREIGN KEY (tenant_id, assignee_id)
        REFERENCES app.ticket_members (tenant_id, user_id) NOT VALID;

CREATE TABLE app.ticket_assignment_change (
    tenant_id uuid NOT NULL,
    ticket_id bigint NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    actor_id uuid NOT NULL,
    previous_assignee_id uuid NOT NULL,
    new_assignee_id uuid NOT NULL,
    intermediary_peer text,
    intermediary_client_id text,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, ticket_id, revision),
    FOREIGN KEY (tenant_id, ticket_id) REFERENCES app.tickets (tenant_id, ticket_id),
    FOREIGN KEY (tenant_id, actor_id) REFERENCES app.ticket_members (tenant_id, user_id),
    FOREIGN KEY (tenant_id, previous_assignee_id) REFERENCES app.ticket_members (tenant_id, user_id),
    FOREIGN KEY (tenant_id, new_assignee_id) REFERENCES app.ticket_members (tenant_id, user_id),
    CHECK (previous_assignee_id <> new_assignee_id),
    CHECK (
        (intermediary_peer IS NULL AND intermediary_client_id IS NULL)
        OR (intermediary_peer IS NOT NULL AND btrim(intermediary_peer) <> ''
            AND intermediary_client_id IS NOT NULL AND btrim(intermediary_client_id) <> '')
    )
);

REVOKE SELECT ON app.tickets FROM tickets_worker;
GRANT SELECT (tenant_id, ticket_id, status, title) ON app.tickets TO tickets_worker;
GRANT SELECT (can_view, can_reassign, can_view_history) ON app.ticket_members TO tickets_app;
GRANT SELECT (tenant_id, ticket_id, assignee_id, revision), UPDATE (assignee_id, revision)
    ON app.tickets TO tickets_app;
GRANT SELECT, INSERT (tenant_id, ticket_id, revision, actor_id, previous_assignee_id, new_assignee_id,
    intermediary_peer, intermediary_client_id) ON app.ticket_assignment_change TO tickets_app;
