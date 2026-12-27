-- +goose Up
ALTER TABLE app.payments
    VALIDATE CONSTRAINT stripe_account_required,
    VALIDATE CONSTRAINT stripe_account_profile;

CREATE TABLE app.stripe_dispatch (
    payment_id uuid PRIMARY KEY REFERENCES app.stripe_intents(payment_id),
    confirm_authorized_at timestamptz,
    stop_reason text CHECK (stop_reason IN ('requires_action', 'expired', 'changed_terms'))
);

GRANT SELECT, INSERT (payment_id), UPDATE (confirm_authorized_at, stop_reason)
    ON app.stripe_dispatch TO paystripe_worker;
