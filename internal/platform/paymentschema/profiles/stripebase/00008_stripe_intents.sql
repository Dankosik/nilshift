-- +goose Up
CREATE TABLE app.stripe_intents (
    payment_id uuid PRIMARY KEY REFERENCES app.payments (payment_id),
    account_id text NOT NULL REFERENCES app.stripe_profile(account_id),
    live_mode boolean NOT NULL CHECK (NOT live_mode),
    intent_id text NOT NULL CHECK (intent_id <> ''),
    UNIQUE (account_id, live_mode, intent_id)
);

GRANT SELECT, INSERT ON app.stripe_intents TO paystripe_worker;
