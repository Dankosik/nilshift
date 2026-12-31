-- +goose Up
CREATE TABLE app.estimate_history_access (
    tenant_id uuid NOT NULL,
    employee_id uuid NOT NULL,
    estimate_id uuid NOT NULL,
    PRIMARY KEY (tenant_id, employee_id, estimate_id),
    FOREIGN KEY (tenant_id, estimate_id) REFERENCES app.estimates
);

GRANT SELECT, DELETE ON app.estimate_history_access TO estimates_app;
GRANT SELECT, INSERT, DELETE ON app.estimate_history_access TO estimates_history_admin;
