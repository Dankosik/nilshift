DO $$
DECLARE
    login text := current_database() || '_reader';
    projection text := current_setting('nilshift.reader_view');
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_class
        WHERE relnamespace = 'app'::regnamespace AND relname::text = projection
          AND relkind = 'v' AND relowner = (current_database() || '_migrator')::regrole
    ) THEN
        RAISE EXCEPTION 'expected a migrator-owned reader view in app';
    END IF;
    EXECUTE format('ALTER ROLE %I IN DATABASE %I SET search_path = app, pg_temp', login, current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), login);
    EXECUTE format('GRANT USAGE ON SCHEMA app TO %I', login);
    EXECUTE format('GRANT SELECT ON app.%I TO %I', projection, login);
END $$;
