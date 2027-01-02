-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('REVOKE DELETE ON app.river_job FROM %I', current_database() || '_worker');
END $$;
-- +goose StatementEnd
