-- +goose Up
REVOKE DELETE ON app.river_job FROM paystripe_worker;
