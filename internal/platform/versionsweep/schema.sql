-- +goose Up
CREATE TABLE app.version_scan (
    singleton boolean PRIMARY KEY CHECK (singleton),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    deleting boolean NOT NULL DEFAULT false,
    key_marker text,
    version_marker text,
    completed_at timestamptz,
    CHECK ((key_marker IS NULL) = (version_marker IS NULL))
);

INSERT INTO app.version_scan (singleton) VALUES (true);

-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('GRANT SELECT, UPDATE (revision, deleting, key_marker, version_marker, completed_at)
        ON app.version_scan TO %I', current_database() || '_worker');
END $$;
-- +goose StatementEnd
