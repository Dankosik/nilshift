-- +goose Up
REVOKE DELETE ON app.river_job FROM payments_worker;
