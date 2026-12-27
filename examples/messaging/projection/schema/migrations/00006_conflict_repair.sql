-- +goose Up
CREATE TABLE app.inbox_conflict_repair (
    quarantine_id uuid PRIMARY KEY REFERENCES app.inbox_quarantine,
    approved_by text NOT NULL CHECK (btrim(approved_by) <> ''),
    evidence text NOT NULL CHECK (btrim(evidence) <> ''),
    repaired_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('GRANT INSERT (quarantine_id, approved_by, evidence) ON app.inbox_conflict_repair TO %I',
                   current_database() || '_worker');
END $$;
-- +goose StatementEnd
