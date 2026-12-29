-- +goose Up
REVOKE DELETE ON app.river_job FROM attachments_worker;
