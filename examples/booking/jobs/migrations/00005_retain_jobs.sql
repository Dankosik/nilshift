-- +goose Up
REVOKE DELETE ON app.river_job FROM booking_worker;
