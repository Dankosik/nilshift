-- +goose Up
REVOKE DELETE ON app.river_job FROM tickets_worker;
