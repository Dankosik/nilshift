-- +goose Up
GRANT USAGE ON SEQUENCE app.river_job_id_seq TO fulfillment_app, fulfillment_worker;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO fulfillment_app, fulfillment_worker;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind)
    ON app.river_job TO fulfillment_app, fulfillment_worker;
GRANT UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
    ON app.river_job TO fulfillment_worker;
GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO fulfillment_worker;
GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO fulfillment_worker;

-- +goose StatementBegin
CREATE FUNCTION app.job_attempt_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state <> 'running' OR NEW.metadata->'nilshift_attempt' IS DISTINCT FROM
        jsonb_build_array(OLD.attempt, (extract(epoch FROM OLD.attempted_at) * 1000000)::bigint) THEN
        RETURN NULL;
    END IF;
    NEW.metadata := NEW.metadata - 'nilshift_attempt';
    RETURN NEW;
END $$;
-- +goose StatementEnd

CREATE TRIGGER job_attempt_guard BEFORE UPDATE OF metadata ON app.river_job
    FOR EACH ROW WHEN (NEW.metadata ? 'nilshift_attempt')
    EXECUTE FUNCTION app.job_attempt_guard();
