-- +goose Up
GRANT SELECT ON app.employees TO confirmations_app;
GRANT INSERT ON app.confirmations TO confirmations_app;
