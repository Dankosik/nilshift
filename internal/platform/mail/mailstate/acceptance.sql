-- +goose Up
CREATE VIEW app.mail_status WITH (security_barrier = true) AS
SELECT
    delivery_key,
    status,
    provider_message_id IS NOT NULL AS accepted,
    false AS delivered,
    NULL::timestamptz AS delivered_at,
    false AS under_review
FROM app.mail_deliveries;

-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('GRANT SELECT ON app.mail_status TO %I', current_database() || '_app');
END $$;
-- +goose StatementEnd
