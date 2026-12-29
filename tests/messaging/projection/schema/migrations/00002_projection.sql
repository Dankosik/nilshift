-- +goose Up
CREATE TABLE app.projection (
    logical_consumer text NOT NULL,
    entity uuid NOT NULL,
    product_id uuid NOT NULL,
    quantity bigint NOT NULL CHECK (quantity BETWEEN 1 AND 2147483647),
    revision bigint NOT NULL CHECK (revision > 0),
    payload_sha256 text NOT NULL,
    PRIMARY KEY (logical_consumer, entity)
);

GRANT SELECT, INSERT, UPDATE (quantity, revision, payload_sha256) ON app.projection TO snapshots_worker;
