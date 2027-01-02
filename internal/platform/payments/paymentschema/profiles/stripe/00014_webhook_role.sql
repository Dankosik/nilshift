-- +goose Up
GRANT SELECT ON app.stripe_profile TO paystripe_webhook;
GRANT SELECT, INSERT (id, source_id, provider_event_id, event_type, body_hash, occurred_at, projection_version, projection),
    UPDATE (river_job_id, state, blocked_reason) ON app.webhook_events TO paystripe_webhook;
GRANT SELECT, INSERT (id, receipt_id, reason, event_type, body_hash, projection_version, projection)
    ON app.webhook_conflicts TO paystripe_webhook;
REVOKE ALL ON app.webhook_events, app.webhook_conflicts FROM paystripe_app;

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION app.webhook_event_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state = 'completed' OR (current_user = 'paystripe_webhook'
        AND ((OLD.river_job_id IS NOT NULL AND NEW.river_job_id IS DISTINCT FROM OLD.river_job_id)
            OR (NEW.state <> OLD.state AND NEW.state <> 'blocked'))) THEN
        RAISE EXCEPTION 'webhook transition denied';
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd

GRANT USAGE ON SEQUENCE app.river_job_id_seq TO paystripe_webhook;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO paystripe_webhook;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states),
    UPDATE (kind) ON app.river_job TO paystripe_webhook;

ALTER TABLE app.river_job ENABLE ROW LEVEL SECURITY;
CREATE POLICY river_access ON app.river_job USING (true);
CREATE POLICY webhook_jobs ON app.river_job AS RESTRICTIVE TO paystripe_webhook
    USING (kind = 'webhook_v1' AND queue = 'webhook');
