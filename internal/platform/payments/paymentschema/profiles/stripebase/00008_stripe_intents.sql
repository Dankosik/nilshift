-- +goose Up
CREATE TABLE app.stripe_profile (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    account_id text UNIQUE NOT NULL CHECK (account_id ~ '^acct_[a-zA-Z0-9_]+$'),
    live_mode boolean NOT NULL DEFAULT false CHECK (NOT live_mode)
);

GRANT SELECT ON app.stripe_profile TO paystripe_app, paystripe_worker;

ALTER TABLE app.payments
    ADD COLUMN stripe_account text,
    ADD CONSTRAINT stripe_account_required CHECK (stripe_account IS NOT NULL) NOT VALID,
    ADD CONSTRAINT stripe_account_profile FOREIGN KEY (stripe_account) REFERENCES app.stripe_profile(account_id) NOT VALID;
GRANT INSERT (stripe_account) ON app.payments TO paystripe_app;

CREATE TABLE app.stripe_intents (
    payment_id uuid PRIMARY KEY REFERENCES app.payments (payment_id),
    account_id text NOT NULL REFERENCES app.stripe_profile(account_id),
    live_mode boolean NOT NULL CHECK (NOT live_mode),
    intent_id text NOT NULL CHECK (intent_id <> ''),
    UNIQUE (account_id, live_mode, intent_id)
);

GRANT SELECT, INSERT ON app.stripe_intents TO paystripe_worker;
