-- +goose Up
REVOKE DELETE ON app.river_job FROM orders_worker;
