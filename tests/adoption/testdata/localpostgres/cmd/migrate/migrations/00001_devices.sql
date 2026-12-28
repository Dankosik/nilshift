-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF has_database_privilege('studio_app', current_database(), 'CONNECT') THEN
        RAISE EXCEPTION 'runtime login opened before release';
    END IF;
END $$;
-- +goose StatementEnd
CREATE TABLE app.devices (id bigint PRIMARY KEY);
GRANT SELECT, INSERT ON app.devices TO studio_app;
