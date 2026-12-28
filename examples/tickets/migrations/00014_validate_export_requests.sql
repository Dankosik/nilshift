-- +goose Up
ALTER TABLE app.export_runs VALIDATE CONSTRAINT ticket_export_input;
