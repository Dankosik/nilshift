-- +goose Up
CREATE TABLE app.resend_attempts (
    delivery_id uuid PRIMARY KEY REFERENCES app.mail_deliveries (delivery_id),
    source_id text NOT NULL CHECK (source_id <> ''),
    recipient jsonb NOT NULL CHECK (jsonb_typeof(recipient) = 'object' AND recipient <> '{}'::jsonb),
    request_witness jsonb NOT NULL,
    authorized_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    hold_reason text CHECK (hold_reason <> ''),
    UNIQUE (delivery_id, source_id)
);

CREATE TABLE app.resend_bindings (
    delivery_id uuid PRIMARY KEY,
    source_id text NOT NULL,
    email_id text NOT NULL CHECK (email_id <> ''),
    FOREIGN KEY (delivery_id, source_id) REFERENCES app.resend_attempts (delivery_id, source_id),
    UNIQUE (source_id, email_id)
);

CREATE TABLE app.mail_delivered (
    delivery_id uuid PRIMARY KEY REFERENCES app.resend_bindings (delivery_id),
    delivered_at timestamptz
);

-- +goose StatementBegin
DO $$
DECLARE
    worker_role text := current_database() || '_worker';
BEGIN
    EXECUTE format('GRANT SELECT, INSERT (delivery_id, source_id, recipient, request_witness), UPDATE (hold_reason)
        ON app.resend_attempts TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT ON app.resend_bindings, app.mail_delivered TO %I', worker_role);
END $$;
-- +goose StatementEnd
