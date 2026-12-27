-- +goose Up
ALTER TABLE app.payments ADD COLUMN poll_until timestamptz;

UPDATE app.payments
SET poll_until = pay_by
WHERE status = 'processing' AND last_error_code IS DISTINCT FROM 'payment_review';

GRANT UPDATE (poll_until) ON app.payments TO paystripe_worker;
