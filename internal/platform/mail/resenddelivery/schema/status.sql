-- +goose Up
CREATE OR REPLACE VIEW app.mail_status WITH (security_barrier = true) AS
SELECT
    d.delivery_key,
    d.status,
    d.provider_message_id IS NOT NULL AS accepted,
    f.delivery_id IS NOT NULL AS delivered,
    f.delivered_at,
    a.hold_reason IS NOT NULL AS under_review
FROM app.mail_deliveries AS d
LEFT JOIN app.resend_attempts AS a ON d.delivery_id = a.delivery_id
LEFT JOIN app.mail_delivered AS f ON d.delivery_id = f.delivery_id;

-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('GRANT SELECT ON app.mail_status TO %I', current_database() || '_app');
END $$;
-- +goose StatementEnd
