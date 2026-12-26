-- +goose Up
CREATE TABLE app.payment_disputes (
    payment_id uuid PRIMARY KEY REFERENCES app.payments (payment_id),
    outcome_event_id uuid REFERENCES app.payment_facts (event_id),
    observed_status text NOT NULL CHECK (observed_status IN ('processing', 'succeeded', 'declined', 'conflict')),
    provider_name text NOT NULL CHECK (provider_name <> ''),
    provider_charge_id text,
    decline_code text,
    evidence_source text NOT NULL CHECK (evidence_source IN ('provider_direct', 'provider_inquiry')),
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (observed_status = 'conflict' OR provider_charge_id IS NOT NULL)
);

GRANT SELECT, INSERT ON app.payment_disputes TO paystripe_worker;
