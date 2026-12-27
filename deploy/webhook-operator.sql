DO $$
DECLARE
    login text := current_database() || '_operator';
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

    IF current_database() = 'paystripe' THEN
        EXECUTE format('REVOKE SELECT, INSERT, UPDATE ON app.stripe_profile, app.stripe_intents,
            app.payment_facts, app.payment_disputes, app.payments FROM %I', login);
    ELSIF current_database() = 'invitations' THEN
        EXECUTE format('REVOKE SELECT, UPDATE ON app.resend_bindings, app.mail_delivered,
            app.resend_attempts, app.mail_deliveries FROM %I', login);
    END IF;
END $$;
