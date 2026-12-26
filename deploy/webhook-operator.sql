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
    EXECUTE format('GRANT SELECT, UPDATE (state, outcome, blocked_reason, reference, completed_at, river_job_id)
        ON app.webhook_events TO %I', login);
    EXECUTE format('GRANT SELECT, UPDATE (resolution, resolved_by, resolved_at, evidence)
        ON app.webhook_conflicts TO %I', login);
    EXECUTE format('GRANT USAGE ON SEQUENCE app.river_job_id_seq TO %I', login);
    EXECUTE format('GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO %I', login);
    EXECUTE format('GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue,
            scheduled_at, state, tags, unique_key, unique_states),
        UPDATE (kind, state, max_attempts, finalized_at, metadata, scheduled_at) ON app.river_job TO %I', login);

    IF current_database() = 'paystripe' THEN
        EXECUTE format('GRANT SELECT ON app.stripe_profile, app.stripe_intents, app.payment_facts TO %I', login);
        EXECUTE format('GRANT SELECT, INSERT ON app.payment_disputes TO %I', login);
        EXECUTE format('GRANT SELECT (payment_id, amount_minor, currency, status, dispatch_count, last_error_code,
            provider_name, provider_charge_id, decline_code, outcome_event_id, inquiry_count),
            UPDATE (last_error_code, inquiry_count) ON app.payments TO %I', login);
    ELSIF current_database() = 'invitations' THEN
        EXECUTE format('GRANT SELECT ON app.resend_bindings, app.mail_delivered TO %I', login);
        EXECUTE format('GRANT SELECT, UPDATE (hold_reason) ON app.resend_attempts TO %I', login);
        EXECUTE format('GRANT SELECT (delivery_id, provider_name, provider_message_id), UPDATE (last_error_code)
            ON app.mail_deliveries TO %I', login);
    END IF;
END $$;
