-- +goose Up
CREATE TABLE app.hall (
    tenant_id uuid NOT NULL,
    id uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    name text NOT NULL CHECK (name <> ''),
    PRIMARY KEY (tenant_id, id)
);

CREATE TABLE app.hall_editor (
    tenant_id uuid NOT NULL,
    hall_id uuid NOT NULL,
    account_id uuid NOT NULL,
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (tenant_id, hall_id, account_id),
    FOREIGN KEY (tenant_id, hall_id) REFERENCES app.hall (tenant_id, id)
);

GRANT SELECT, UPDATE (name, revision) ON app.hall TO halls_app;
GRANT SELECT, UPDATE (lock_anchor) ON app.hall_editor TO halls_app;
