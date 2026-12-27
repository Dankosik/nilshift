-- +goose Up
CREATE TABLE app.payment_publications (
    event_id uuid PRIMARY KEY REFERENCES app.payment_facts(event_id),
    job_id bigint NOT NULL UNIQUE CHECK (job_id > 0),
    binding_digest bytea NOT NULL CHECK (octet_length(binding_digest) = 32)
);

-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('GRANT SELECT, INSERT ON app.payment_publications TO %I', current_database() || '_worker');
END $$;
-- +goose StatementEnd
