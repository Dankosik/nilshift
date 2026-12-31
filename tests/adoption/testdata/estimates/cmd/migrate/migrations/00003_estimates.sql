-- +goose Up
CREATE TABLE app.estimates (
    tenant_id uuid NOT NULL,
    id uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    lock_only boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (tenant_id, id)
);

-- +goose StatementBegin
CREATE FUNCTION app.require_new_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.revision <= OLD.revision THEN
        RAISE EXCEPTION 'new revision required' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd

CREATE TRIGGER require_new_revision BEFORE UPDATE OF revision, amount_minor ON app.estimates
    FOR EACH ROW EXECUTE FUNCTION app.require_new_revision();

CREATE TABLE app.estimate_access (
    tenant_id uuid NOT NULL,
    estimate_id uuid NOT NULL,
    employee_id uuid NOT NULL,
    can_approve boolean NOT NULL DEFAULT false,
    lock_only boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (tenant_id, estimate_id, employee_id),
    FOREIGN KEY (tenant_id, estimate_id) REFERENCES app.estimates
);

CREATE TABLE app.estimate_approvals (
    number bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id uuid NOT NULL,
    estimate_id uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    employee_id uuid NOT NULL,
    request_key uuid NOT NULL,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (tenant_id, estimate_id) REFERENCES app.estimates,
    CONSTRAINT approval_per_revision UNIQUE (tenant_id, estimate_id, revision),
    CONSTRAINT approval_per_request UNIQUE (tenant_id, employee_id, request_key)
);

GRANT SELECT, UPDATE (lock_only) ON app.estimates, app.estimate_access TO estimates_app;
GRANT SELECT, INSERT ON app.estimate_approvals TO estimates_app;
