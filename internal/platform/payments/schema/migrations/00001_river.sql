-- +goose Up
CREATE TABLE app.request_receipt (
    tenant_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation <> ''),
    idempotency_key uuid NOT NULL CHECK (idempotency_key <> '00000000-0000-0000-0000-000000000000'),
    comparison_version bigint NOT NULL CHECK (comparison_version > 0),
    intent jsonb NOT NULL,
    response_version bigint NOT NULL CHECK (response_version > 0),
    http_status bigint NOT NULL CHECK (http_status BETWEEN 200 AND 299),
    response jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)
);

CREATE TABLE app.payments (
    payment_id uuid PRIMARY KEY CHECK (payment_id <> '00000000-0000-0000-0000-000000000000'),
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    principal_id uuid NOT NULL CHECK (principal_id <> '00000000-0000-0000-0000-000000000000'),
    reservation_id uuid NOT NULL CHECK (reservation_id <> '00000000-0000-0000-0000-000000000000'),
    order_id uuid NOT NULL CHECK (order_id <> '00000000-0000-0000-0000-000000000000'),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    payment_token text CHECK (payment_token IS NULL OR (payment_token <> '' AND char_length(payment_token) <= 256)),
    pay_by timestamptz NOT NULL,
    poll_until timestamptz,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN (
        'pending', 'uncertain', 'processing', 'succeeded', 'declined'
    )),
    dispatch_count bigint NOT NULL DEFAULT 0 CHECK (dispatch_count >= 0),
    inquiry_count bigint NOT NULL DEFAULT 0 CHECK (inquiry_count >= 0),
    uncertain_since timestamptz,
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_charge_id text CHECK (provider_charge_id IS NULL OR provider_charge_id <> ''),
    decline_code text CHECK (decline_code IS NULL OR decline_code <> ''),
    evidence_source text CHECK (evidence_source IS NULL OR evidence_source IN (
        'provider_direct', 'provider_inquiry', 'operator_verified', 'operator_asserted', 'pre_send_rejected'
    )),
    outcome_event_id uuid CHECK (outcome_event_id IS NULL OR outcome_event_id <> '00000000-0000-0000-0000-000000000000'),
    last_error_code text CHECK (last_error_code IS NULL OR last_error_code <> ''),
    river_job_id bigint,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finalized_at timestamptz,
    CHECK (status <> 'uncertain' OR uncertain_since IS NOT NULL),
    CHECK (status <> 'processing' OR provider_charge_id IS NOT NULL),
    CHECK (status <> 'succeeded' OR (provider_name IS NOT NULL AND provider_charge_id IS NOT NULL AND evidence_source IS NOT NULL AND outcome_event_id IS NOT NULL AND finalized_at IS NOT NULL AND payment_token IS NULL)),
    CHECK (status <> 'declined' OR (decline_code IS NOT NULL AND evidence_source IS NOT NULL AND outcome_event_id IS NOT NULL AND finalized_at IS NOT NULL AND payment_token IS NULL))
);

CREATE UNIQUE INDEX payments_reservation_unique_idx
    ON app.payments (tenant_id, reservation_id);
CREATE INDEX payments_open_idx
    ON app.payments (created_at)
    WHERE status NOT IN ('succeeded', 'declined');

CREATE TABLE app.payment_facts (
    event_id uuid PRIMARY KEY CHECK (event_id <> '00000000-0000-0000-0000-000000000000'),
    payment_id uuid NOT NULL UNIQUE REFERENCES app.payments (payment_id),
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    reservation_id uuid NOT NULL CHECK (reservation_id <> '00000000-0000-0000-0000-000000000000'),
    order_id uuid NOT NULL CHECK (order_id <> '00000000-0000-0000-0000-000000000000'),
    outcome text NOT NULL CHECK (outcome IN ('succeeded', 'declined')),
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_charge_id text CHECK (provider_charge_id IS NULL OR provider_charge_id <> ''),
    decline_code text CHECK (decline_code IS NULL OR decline_code <> ''),
    evidence_source text NOT NULL CHECK (evidence_source IN (
        'provider_direct', 'provider_inquiry', 'operator_verified', 'operator_asserted', 'pre_send_rejected'
    )),
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (outcome <> 'succeeded' OR (provider_name IS NOT NULL AND provider_charge_id IS NOT NULL AND decline_code IS NULL)),
    CHECK (outcome <> 'declined' OR decline_code IS NOT NULL)
);

CREATE INDEX payment_facts_tenant_reservation_idx
    ON app.payment_facts (tenant_id, reservation_id, decided_at);

CREATE TABLE app.settlement_mode (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    mode text NOT NULL CHECK (mode IN ('local', 'events'))
);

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

-- +goose StatementBegin
DO $$
DECLARE
    app_role text := current_database() || '_app';
    worker_role text := current_database() || '_worker';
BEGIN
    EXECUTE format('GRANT USAGE ON SEQUENCE app.river_job_id_seq TO %I, %I', app_role, worker_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO %I, %I', app_role, worker_role);
    EXECUTE format('GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind)
        ON app.river_job TO %I, %I', app_role, worker_role);
    EXECUTE format('GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
        ON app.river_job TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT ON app.request_receipt TO %I', app_role);
    EXECUTE format('GRANT SELECT (payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
        pay_by, status, decline_code, last_error_code, created_at, finalized_at),
        INSERT (payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, payment_token, pay_by)
        ON app.payments TO %I', app_role);
    EXECUTE format('GRANT SELECT, UPDATE (payment_token, status, dispatch_count, inquiry_count, uncertain_since, poll_until,
        provider_name, provider_charge_id, decline_code, evidence_source, outcome_event_id, last_error_code, river_job_id, finalized_at)
        ON app.payments TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT ON app.payment_facts, app.payment_disputes TO %I', worker_role);
    EXECUTE format('GRANT SELECT ON app.settlement_mode TO %I', worker_role);
END $$;
-- +goose StatementEnd
