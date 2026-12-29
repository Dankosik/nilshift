-- +goose Up
REVOKE DELETE ON app.river_job FROM invitations_worker;
