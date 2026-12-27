-- +goose Up
CREATE TABLE app.trips (
    logical_consumer text NOT NULL,
    entity text NOT NULL,
    revision bigint NOT NULL,
    metres bigint NOT NULL,
    PRIMARY KEY (logical_consumer,entity)
);
CREATE VIEW app.inbox_positions AS SELECT logical_consumer,entity,revision FROM app.trips;
GRANT SELECT ON app.inbox_positions TO mileage_worker;
GRANT SELECT, INSERT, UPDATE (metres, revision) ON app.trips TO mileage_worker;
