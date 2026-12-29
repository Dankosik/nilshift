-- +goose Up
CREATE VIEW app.file_cleanup WITH (security_invoker = true) AS
SELECT object_key, next_cleanup_at
FROM app.attachment_upload
WHERE state = 'expired'
WITH LOCAL CHECK OPTION;

GRANT SELECT, UPDATE (next_cleanup_at) ON app.file_cleanup TO attachments_worker;
