-- +goose Up
CREATE TABLE app.ticket_users (
    user_id uuid PRIMARY KEY CHECK (user_id <> '00000000-0000-0000-0000-000000000000'),
    issuer text NOT NULL CHECK (issuer <> ''),
    subject text NOT NULL CHECK (subject <> ''),
    UNIQUE (issuer, subject)
);

CREATE TABLE app.ticket_members (
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    user_id uuid NOT NULL REFERENCES app.ticket_users (user_id),
    active boolean NOT NULL,
    can_export boolean NOT NULL,
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (tenant_id, user_id)
);

CREATE TABLE app.tickets (
    tenant_id uuid NOT NULL,
    ticket_id bigint NOT NULL CHECK (ticket_id > 0),
    status text NOT NULL CHECK (status IN ('open', 'closed')),
    title text NOT NULL CHECK (octet_length(title) BETWEEN 1 AND 4096),
    PRIMARY KEY (tenant_id, ticket_id)
);

CREATE TABLE app.ticket_exports (
    export_id uuid PRIMARY KEY CHECK (export_id <> '00000000-0000-0000-0000-000000000000'),
    tenant_id uuid NOT NULL,
    user_id uuid NOT NULL,
    intent_version bigint NOT NULL CHECK (intent_version = 1),
    format text NOT NULL CHECK (format = 'csv'),
    filter_status text NOT NULL CHECK (filter_status IN ('open', 'closed')),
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
    FOREIGN KEY (tenant_id, user_id) REFERENCES app.ticket_members (tenant_id, user_id),
    CHECK (finalized_at >= created_at),
    CHECK (snapshot_at BETWEEN created_at AND finalized_at),
    CHECK (expires_at = finalized_at + interval '24 hours'),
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

CREATE INDEX ticket_exports_pending_idx ON app.ticket_exports (created_at, export_id)
    WHERE status = 'pending';
CREATE INDEX ticket_exports_cleanup_idx ON app.ticket_exports (expires_at, export_id)
    WHERE result_bytes IS NOT NULL;

GRANT SELECT ON app.ticket_users TO tickets_app;
GRANT SELECT (tenant_id, user_id, active, can_export), UPDATE (lock_anchor)
    ON app.ticket_members TO tickets_app, tickets_worker;
GRANT SELECT ON app.tickets TO tickets_worker;
GRANT SELECT, INSERT (export_id, tenant_id, user_id, intent_version, format, filter_status, river_job_id)
    ON app.ticket_exports TO tickets_app;
GRANT SELECT, UPDATE (status, generation, lease_until, snapshot_at, finalized_at, expires_at,
    result_bytes, size_bytes, cleaned_at, failure_code) ON app.ticket_exports TO tickets_worker;
