-- +goose Up
CREATE TABLE app.hall_viewer (
    tenant_id uuid NOT NULL,
    hall_id uuid NOT NULL,
    account_id uuid NOT NULL,
    PRIMARY KEY (tenant_id, hall_id, account_id),
    FOREIGN KEY (tenant_id, hall_id) REFERENCES app.hall (tenant_id, id)
);

GRANT SELECT ON app.hall_viewer TO halls_app;
