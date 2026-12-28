-- +goose Up
CREATE TABLE app.members (id bigint PRIMARY KEY);
GRANT SELECT ON app.members TO studio_app;
