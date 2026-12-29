-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS cleanup_due ON app.attachment_upload (next_cleanup_at, upload_id) WHERE state = 'expired';
