-- +goose Up
ALTER TABLE app.resend_attempts ADD COLUMN request_witness jsonb;
GRANT INSERT (request_witness) ON app.resend_attempts TO invitations_worker;
