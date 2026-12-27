CREATE OR REPLACE VIEW diagnostics.webhook_receipts WITH (security_barrier = true) AS
SELECT e.id AS receipt_id, current_database() AS owner, e.created_at, e.state, e.completed_at, e.river_job_id,
    CASE WHEN e.state <> 'completed' THEN now() - e.created_at END AS age,
    coalesce(j.state::text, 'missing') AS job_state, j.attempt, j.max_attempts,
    CASE WHEN e.state = 'blocked' THEN
        CASE WHEN e.blocked_reason IN ('conflict', 'disputed', 'insufficient', 'unbound',
            'binding_missing', 'binding_changed', 'payment_dispute', 'unsupported_projection',
            'status_unconfirmed', 'status_unavailable', 'unsupported_delivery_projection',
            'no_authorized_attempt', 'missing_proof', 'invalid_source_or_projection',
            'awaiting_binding', 'resend_unavailable', 'missing_binding',
            'send_conflict', 'recipient_conflict', 'tag_conflict', 'email_conflict')
            THEN e.blocked_reason ELSE 'product_review' END
        WHEN e.state = 'pending' THEN
        CASE WHEN j.id IS NULL THEN 'missing'
            WHEN j.state = 'discarded' THEN 'exhausted'
            WHEN j.state = 'cancelled' THEN 'cancelled'
            WHEN j.state = 'completed' THEN 'unresolved' END
        WHEN e.outcome IN ('applied', 'already_applied', 'operator_closed', 'stale') THEN e.outcome END AS reason,
    CASE WHEN e.reference ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN e.reference END AS reference,
    (SELECT count(*) FROM app.webhook_conflicts c WHERE c.receipt_id=e.id AND c.resolved_at IS NULL) AS open_conflicts
FROM app.webhook_events e
LEFT JOIN app.river_job j ON j.id=e.river_job_id AND j.kind='webhook_v1'
    AND j.queue='webhook' AND j.args->>'receipt_id'=e.id::text;

CREATE OR REPLACE VIEW diagnostics.webhook_conflicts WITH (security_barrier = true) AS
SELECT id AS conflict_id, receipt_id, current_database() AS owner, created_at, resolved_at,
    CASE WHEN reason IN ('type_changed','projection_changed') THEN reason END AS reason,
    CASE WHEN resolution IN ('resume','close') THEN resolution END AS resolution
FROM app.webhook_conflicts;

CREATE OR REPLACE VIEW diagnostics.webhook_actions WITH (security_barrier = true) AS
SELECT operation_id, receipt_id, conflict_id, action, decision, river_job_id, recorded_at
FROM app.webhook_actions;
