-- +goose Up
CREATE TABLE app.holds (
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    sku text NOT NULL CHECK (sku <> ''),
    quantity bigint NOT NULL CHECK (quantity > 0),
    status text NOT NULL DEFAULT 'held' CHECK (status IN ('held', 'captured', 'released')),
    release_count bigint NOT NULL DEFAULT 0 CHECK (release_count >= 0),
    released_at timestamptz,
    CHECK (status <> 'released' OR (release_count = 1 AND released_at IS NOT NULL)),
    CHECK (status = 'released' OR (release_count = 0 AND released_at IS NULL))
);

GRANT SELECT (id, sku, quantity, status, release_count, released_at),
    INSERT (id, sku, quantity),
    UPDATE (status) ON app.holds TO fulfillment_app;

GRANT SELECT (id, status, release_count),
    UPDATE (status, release_count, released_at) ON app.holds TO fulfillment_worker;
