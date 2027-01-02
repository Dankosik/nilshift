-- +goose Up
ALTER TABLE app.permit ADD COLUMN summary text;
ALTER TABLE app.permit_fulfillment ADD COLUMN release_tag text;

CREATE TABLE app.permit_viewer (
    tenant_id uuid NOT NULL,
    account_id uuid NOT NULL,
    PRIMARY KEY (tenant_id, account_id)
);

GRANT SELECT ON app.permit_viewer TO handoff_app;

CREATE OR REPLACE VIEW app.permit_board WITH (security_barrier = true) AS
SELECT
    p.tenant_id,
    p.id AS permit_id,
    p.code,
    coalesce(f.status, 'pending') AS status,
    coalesce(f.release_tag, 'unreleased') AS release_tag
FROM app.permit AS p
LEFT JOIN app.permit_fulfillment AS f
    ON f.tenant_id = p.tenant_id AND f.permit_id = p.id;
