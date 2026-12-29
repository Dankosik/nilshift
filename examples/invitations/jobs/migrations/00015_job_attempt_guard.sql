-- +goose Up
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
