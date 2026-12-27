-- +goose Up
CREATE TABLE app.trips (
    logical_consumer text NOT NULL,
    entity text NOT NULL,
    metres bigint NOT NULL,
    PRIMARY KEY (logical_consumer,entity)
);
GRANT SELECT, INSERT, UPDATE (metres) ON app.trips TO mileage_worker;
