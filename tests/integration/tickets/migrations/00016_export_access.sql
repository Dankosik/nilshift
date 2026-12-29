-- +goose Up
REVOKE SELECT (can_view, can_reassign, can_view_history) ON app.ticket_members FROM tickets_app;
REVOKE SELECT (tenant_id, ticket_id, assignee_id, revision), UPDATE (assignee_id, revision)
    ON app.tickets FROM tickets_app;
REVOKE SELECT, INSERT (tenant_id, ticket_id, revision, actor_id, previous_assignee_id, new_assignee_id,
    intermediary_peer, intermediary_client_id) ON app.ticket_assignment_change FROM tickets_app;
