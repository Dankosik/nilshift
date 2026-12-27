-- +goose Up
REVOKE DELETE ON app.river_job FROM museum_worker;
