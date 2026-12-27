-- +goose Up
CREATE TABLE app.staff (
    id uuid PRIMARY KEY,
    issuer text NOT NULL,
    subject text NOT NULL,
    active boolean NOT NULL,
    UNIQUE (issuer, subject)
);

GRANT SELECT ON app.staff TO staff_app;
