CREATE OR REPLACE VIEW diagnostics.resend_delivery WITH (security_barrier = true) AS
SELECT
    a.source_id,
    a.delivery_id,
    a.authorized_at,
    a.hold_reason IS NOT NULL AS held,
    b.email_id IS NULL AS needs_binding,
    d.status AS send_status,
    f.delivery_id IS NOT NULL AS delivered,
    f.delivered_at,
    d.river_job_id
FROM app.resend_attempts AS a
JOIN app.mail_deliveries AS d ON d.delivery_id = a.delivery_id
LEFT JOIN app.resend_bindings AS b ON b.delivery_id = a.delivery_id
LEFT JOIN app.mail_delivered AS f ON f.delivery_id = a.delivery_id;

CREATE OR REPLACE VIEW diagnostics.resend_gaps WITH (security_barrier = true) AS
SELECT source_id, delivery_id, authorized_at, held, needs_binding, send_status, delivered
FROM diagnostics.resend_delivery
WHERE NOT delivered OR held;
