-- +goose Up
CREATE TABLE app.warehouse_access (
 tenant_id uuid NOT NULL, user_id uuid NOT NULL, warehouse text NOT NULL,
 download boolean NOT NULL,
 lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
 PRIMARY KEY (tenant_id, user_id, warehouse)
);
CREATE TABLE app.shipments (
 tenant_id uuid NOT NULL, warehouse text NOT NULL, shipped_on date NOT NULL, units bigint NOT NULL
);
GRANT SELECT, UPDATE(lock_anchor) ON app.warehouse_access TO shipping_app, shipping_worker;
GRANT SELECT ON app.shipments TO shipping_worker;
