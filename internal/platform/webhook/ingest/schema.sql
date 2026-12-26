-- +goose Up
CREATE TABLE app.webhook_events (
    id uuid PRIMARY KEY,
    source_id text NOT NULL CHECK (source_id <> ''),
    provider_event_id text NOT NULL CHECK (provider_event_id <> ''),
    event_type text NOT NULL CHECK (event_type <> ''),
    body_hash bytea NOT NULL CHECK (octet_length(body_hash) = 32),
    occurred_at timestamptz NOT NULL,
    projection_version integer NOT NULL CHECK (projection_version > 0),
    projection jsonb NOT NULL CHECK (projection <> 'null'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    river_job_id bigint UNIQUE,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'completed', 'blocked')),
    blocked_reason text CHECK (blocked_reason <> ''),
    outcome text CHECK (outcome <> ''),
    reference text CHECK (reference <> ''),
    completed_at timestamptz,
    UNIQUE (source_id, provider_event_id),
    CHECK ((state = 'blocked') = (blocked_reason IS NOT NULL)),
    CHECK ((state = 'completed') = (completed_at IS NOT NULL)),
    CHECK ((state = 'completed') = (outcome IS NOT NULL))
);

CREATE INDEX webhook_events_pending ON app.webhook_events (created_at) WHERE state = 'pending';

CREATE TABLE app.webhook_conflicts (
    id uuid PRIMARY KEY,
    receipt_id uuid NOT NULL REFERENCES app.webhook_events (id),
    reason text NOT NULL CHECK (reason <> ''),
    event_type text NOT NULL CHECK (event_type <> ''),
    body_hash bytea NOT NULL CHECK (octet_length(body_hash) = 32),
    projection_version integer CHECK (projection_version > 0),
    projection jsonb,
    owner text NOT NULL DEFAULT current_database(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_by text CHECK (resolved_by <> ''),
    resolution text CHECK (resolution <> ''),
    evidence text CHECK (evidence <> ''),
    resolved_at timestamptz,
    UNIQUE (receipt_id, event_type, body_hash),
    CHECK ((projection_version IS NULL) = (projection IS NULL)),
    CHECK (num_nonnulls(resolved_at, resolved_by, resolution, evidence) IN (0, 4))
);

-- +goose StatementBegin
CREATE FUNCTION app.webhook_event_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state = 'completed' OR (current_user = current_database() || '_app'
        AND ((OLD.river_job_id IS NOT NULL AND NEW.river_job_id IS DISTINCT FROM OLD.river_job_id)
            OR (NEW.state <> OLD.state AND NEW.state <> 'blocked'))) THEN
        RAISE EXCEPTION 'webhook transition denied';
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd

CREATE TRIGGER webhook_event_guard BEFORE UPDATE ON app.webhook_events
    FOR EACH ROW EXECUTE FUNCTION app.webhook_event_guard();

-- +goose StatementBegin
CREATE FUNCTION app.webhook_attempt_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state <> 'running' OR NEW.metadata->'webhook_attempt' IS DISTINCT FROM
        jsonb_build_array(OLD.attempt, (extract(epoch FROM OLD.attempted_at) * 1000000)::bigint) THEN
        RETURN NULL;
    END IF;
    NEW.metadata := NEW.metadata - 'webhook_attempt';
    RETURN NEW;
END $$;
-- +goose StatementEnd

CREATE TRIGGER webhook_attempt_guard BEFORE UPDATE OF metadata ON app.river_job
    FOR EACH ROW WHEN (OLD.kind = 'webhook_v1' AND NEW.metadata ? 'webhook_attempt')
    EXECUTE FUNCTION app.webhook_attempt_guard();

-- +goose StatementBegin
DO $$
DECLARE
    app_role text := current_database() || '_app';
    worker_role text := current_database() || '_worker';
BEGIN
    EXECUTE format('GRANT SELECT, INSERT (id, source_id, provider_event_id, event_type, body_hash, occurred_at, projection_version, projection),
        UPDATE (river_job_id, state, blocked_reason) ON app.webhook_events TO %I', app_role);
    EXECUTE format('GRANT SELECT, INSERT (id, receipt_id, reason, event_type, body_hash, projection_version, projection)
        ON app.webhook_conflicts TO %I', app_role);
    EXECUTE format('GRANT SELECT, UPDATE (state, blocked_reason, outcome, reference, completed_at)
        ON app.webhook_events TO %I', worker_role);
    EXECUTE format('GRANT SELECT ON app.webhook_conflicts TO %I', worker_role);
END $$;
-- +goose StatementEnd
