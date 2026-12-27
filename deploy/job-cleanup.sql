DO $$
DECLARE
    login text := current_database() || '_cleanup';
BEGIN
    EXECUTE format('ALTER ROLE %I IN DATABASE %I SET search_path = app, pg_temp', login, current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), login);
    EXECUTE format('GRANT USAGE ON SCHEMA app TO %I', login);
    EXECUTE format('GRANT SELECT, DELETE, UPDATE (tags) ON app.river_job TO %I', login);
END $$;
