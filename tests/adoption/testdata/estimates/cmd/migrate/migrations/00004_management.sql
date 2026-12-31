-- +goose Up
ALTER TABLE app.estimate_access ADD COLUMN can_manage boolean NOT NULL DEFAULT false;

GRANT DELETE ON app.estimate_access TO estimates_app;
GRANT UPDATE (revision, amount_minor) ON app.estimates TO estimates_app;
REVOKE UPDATE (lock_only) ON app.estimates FROM estimates_app;
