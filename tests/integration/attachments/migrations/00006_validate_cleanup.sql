-- +goose Up
ALTER TABLE app.attachment_upload VALIDATE CONSTRAINT cleanup_schedule;
