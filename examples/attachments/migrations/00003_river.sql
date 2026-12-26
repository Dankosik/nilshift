-- +goose Up
GRANT USAGE ON SEQUENCE app.river_job_id_seq TO attachments_worker;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO attachments_worker;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states),
    DELETE, UPDATE (kind, attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
    ON app.river_job TO attachments_worker;
GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO attachments_worker;
GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO attachments_worker;
GRANT SELECT (version_id) ON app.attachment_upload TO attachments_worker;

CREATE TABLE app.attachment_scan (
    singleton boolean PRIMARY KEY CHECK (singleton),
    revision bigint NOT NULL DEFAULT 0,
    deleting boolean NOT NULL DEFAULT false,
    key_marker text,
    version_marker text,
    completed_at timestamptz,
    CHECK ((key_marker IS NULL) = (version_marker IS NULL))
);

INSERT INTO app.attachment_scan (singleton) VALUES (true);

GRANT SELECT, UPDATE (revision, deleting, key_marker, version_marker, completed_at)
    ON app.attachment_scan TO attachments_worker;
