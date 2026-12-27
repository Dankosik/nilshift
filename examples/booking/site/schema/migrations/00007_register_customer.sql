-- +goose Up
GRANT INSERT (issuer, subject) ON app.customers TO booking_app;
