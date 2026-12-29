-- +goose Up
-- squawk-ignore renaming-object
ALTER VIEW app.export_runs RENAME TO legacy_ticket_exports;
