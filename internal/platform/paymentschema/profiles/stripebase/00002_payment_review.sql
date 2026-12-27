-- +goose Up
GRANT SELECT (last_error_code) ON app.payments TO paystripe_app;
