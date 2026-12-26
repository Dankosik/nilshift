-- +goose Up
CREATE TABLE app.stripe_profile (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    account_id text UNIQUE NOT NULL CHECK (account_id ~ '^acct_[a-zA-Z0-9_]+$'),
    live_mode boolean NOT NULL DEFAULT false CHECK (NOT live_mode)
);

ALTER TABLE app.payments ADD COLUMN stripe_account text NOT NULL REFERENCES app.stripe_profile(account_id);
ALTER TABLE app.stripe_intents ADD FOREIGN KEY (account_id) REFERENCES app.stripe_profile(account_id),
    ADD CHECK (NOT live_mode);

CREATE TABLE app.stripe_dispatch (
    payment_id uuid PRIMARY KEY REFERENCES app.stripe_intents(payment_id),
    confirm_authorized_at timestamptz,
    stop_reason text CHECK (stop_reason IN ('requires_action', 'expired', 'changed_terms'))
);

GRANT SELECT ON app.stripe_profile TO paystripe_app, paystripe_worker;
GRANT INSERT (stripe_account) ON app.payments TO paystripe_app;
GRANT SELECT, INSERT (payment_id), UPDATE (confirm_authorized_at, stop_reason)
    ON app.stripe_dispatch TO paystripe_worker;
