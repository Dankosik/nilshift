-- +goose Up
CREATE TABLE app.permit_issuer (
    tenant_id uuid NOT NULL,
    account_id uuid NOT NULL,
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (tenant_id, account_id)
);

CREATE TABLE app.permit (
    tenant_id uuid NOT NULL,
    id uuid NOT NULL,
    author_id uuid NOT NULL,
    request_key uuid NOT NULL,
    code text NOT NULL CHECK (code <> ''),
    accepted_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, author_id, request_key)
);

CREATE TABLE app.permit_fulfillment (
    tenant_id uuid NOT NULL,
    permit_id uuid NOT NULL,
    code text NOT NULL CHECK (code <> ''),
    status text NOT NULL CHECK (status = 'issued'),
    fulfilled_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, permit_id),
    FOREIGN KEY (tenant_id, permit_id) REFERENCES app.permit (tenant_id, id)
);

CREATE VIEW app.permit_board WITH (security_barrier = true) AS
SELECT
    p.tenant_id,
    p.id AS permit_id,
    p.code,
    coalesce(f.status, 'pending') AS status
FROM app.permit AS p
LEFT JOIN app.permit_fulfillment AS f
    ON f.tenant_id = p.tenant_id AND f.permit_id = p.id;

GRANT SELECT, UPDATE (lock_anchor) ON app.permit_issuer TO handoff_app;
GRANT SELECT, INSERT ON app.permit TO handoff_app;
GRANT SELECT, INSERT ON app.permit_fulfillment TO handoff_worker;
