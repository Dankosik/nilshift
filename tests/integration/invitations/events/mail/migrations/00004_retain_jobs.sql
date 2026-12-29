-- +goose Up
REVOKE DELETE ON app.river_job FROM mail_worker;
