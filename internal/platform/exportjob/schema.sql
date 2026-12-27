-- +goose Up
CREATE TABLE app.export_runs (
    export_id uuid PRIMARY KEY CHECK (export_id <> '00000000-0000-0000-0000-000000000000'),
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    user_id uuid NOT NULL CHECK (user_id <> '00000000-0000-0000-0000-000000000000'),
    intent_version bigint NOT NULL CHECK (intent_version > 0),
    input jsonb NOT NULL CHECK (
        octet_length(input::text) <= 16384 AND input ?& ARRAY['filter','lifetime_us']
        AND jsonb_typeof(input->'filter') = 'object'
        AND jsonb_typeof(input->'lifetime_us') = 'number'
        AND (input->>'lifetime_us')::bigint BETWEEN 1 AND 9223372036854775
    ),
    river_job_id bigint NOT NULL UNIQUE CHECK (river_job_id > 0),
    status text NOT NULL DEFAULT 'pending',
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    snapshot_at timestamptz,
    finalized_at timestamptz,
    expires_at timestamptz,
    result_bytes bytea,
    size_bytes bigint CHECK (size_bytes BETWEEN 1 AND 1048576),
    cleaned_at timestamptz,
    failure_code text CHECK (failure_code IN (
        'attempts_exhausted', 'execution_lost', 'result_too_large', 'access_revoked')),
    CHECK (finalized_at >= created_at),
    CHECK (snapshot_at BETWEEN created_at AND finalized_at),
    CHECK (expires_at = finalized_at + (input->>'lifetime_us')::bigint * interval '1 microsecond'),
    CHECK (cleaned_at >= expires_at),
    CHECK (octet_length(result_bytes) = size_bytes),
    CHECK (
        (status = 'pending' AND finalized_at IS NULL AND failure_code IS NULL
            AND (generation > 0) = (lease_until IS NOT NULL))
        OR (status = 'failed' AND finalized_at IS NOT NULL AND failure_code IS NOT NULL
            AND lease_until IS NULL)
        OR (status = 'succeeded' AND finalized_at IS NOT NULL AND failure_code IS NULL
            AND lease_until IS NULL AND generation > 0)
    ),
    CHECK (
        (status = 'succeeded' AND snapshot_at IS NOT NULL AND expires_at IS NOT NULL
            AND size_bytes IS NOT NULL AND (result_bytes IS NULL) = (cleaned_at IS NOT NULL))
        OR (status <> 'succeeded' AND snapshot_at IS NULL AND expires_at IS NULL
            AND size_bytes IS NULL AND result_bytes IS NULL AND cleaned_at IS NULL)
    )
);

CREATE INDEX export_runs_pending_idx ON app.export_runs (created_at, export_id)
    WHERE status = 'pending';
CREATE INDEX export_runs_cleanup_idx ON app.export_runs (expires_at, export_id)
    WHERE result_bytes IS NOT NULL;

-- +goose StatementBegin
DO $$
DECLARE
    app_role text := current_database() || '_app';
    worker_role text := current_database() || '_worker';
BEGIN
    IF NOT has_schema_privilege(app_role, 'app', 'USAGE') OR NOT has_schema_privilege(worker_role, 'app', 'USAGE') THEN
        RAISE EXCEPTION 'missing export role grants';
    END IF;
    EXECUTE format('GRANT SELECT, INSERT (export_id, tenant_id, user_id, intent_version, input, river_job_id)
        ON app.export_runs TO %I', app_role);
    EXECUTE format('GRANT SELECT, UPDATE (status, generation, lease_until, snapshot_at, finalized_at,
        expires_at, result_bytes, size_bytes, cleaned_at, failure_code) ON app.export_runs TO %I', worker_role);
END $$;
-- +goose StatementEnd
