-- +goose Up
CREATE TABLE app.pickup (
    rental_id uuid PRIMARY KEY,
    started_at timestamptz NOT NULL
);
GRANT INSERT ON app.pickup TO rentals_worker;
GRANT SELECT ON app.pickup TO rentals_app;
