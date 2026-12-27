-- +goose Up
CREATE TABLE app.moves (event_id uuid PRIMARY KEY, metres bigint NOT NULL);
GRANT INSERT ON app.moves TO journal_worker;
