DO $$
DECLARE
    login text := current_database() || '_operator';
    tbl record;
BEGIN
    EXECUTE format('ALTER ROLE %I IN DATABASE %I SET search_path = app, pg_temp', login, current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), login);
    EXECUTE format('GRANT USAGE ON SCHEMA app TO %I', login);
    EXECUTE format('GRANT SELECT ON app.webhook_operators TO %I', login);
    EXECUTE format('GRANT SELECT, INSERT (operation_id, receipt_id, conflict_id, evidence_id, action, decision, river_job_id)
        ON app.webhook_actions TO %I', login);
    EXECUTE format('REVOKE SELECT, UPDATE ON app.webhook_events, app.webhook_conflicts FROM %I', login);
    EXECUTE format('GRANT SELECT (id, source_id, state, river_job_id), UPDATE (state, outcome, blocked_reason, completed_at, river_job_id)
        ON app.webhook_events TO %I', login);
    EXECUTE format('GRANT SELECT (id, receipt_id, resolved_at), UPDATE (resolution, resolved_by, resolved_at, evidence)
        ON app.webhook_conflicts TO %I', login);
    EXECUTE format('GRANT USAGE ON SEQUENCE app.river_job_id_seq TO %I', login);
    EXECUTE format('GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO %I', login);
    EXECUTE format('GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue,
            scheduled_at, state, tags, unique_key, unique_states),
        UPDATE (kind, state, max_attempts, finalized_at, metadata, scheduled_at) ON app.river_job TO %I', login);

    FOR tbl IN
        SELECT tablename
        FROM pg_catalog.pg_tables
        WHERE schemaname = 'app'
          AND tablename NOT IN ('webhook_operators', 'webhook_actions', 'webhook_events', 'webhook_conflicts', 'river_job')
    LOOP
        EXECUTE format('REVOKE SELECT, INSERT, UPDATE, DELETE ON app.%I FROM %I', tbl.tablename, login);
    END LOOP;
END $$;
