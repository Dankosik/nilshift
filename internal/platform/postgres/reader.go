package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewReaderPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	open, err := PrepareReaderPool(ctx, owner, cfg)
	if err != nil {
		return nil, err
	}
	return open()
}

func PrepareReaderPool(ctx context.Context, owner string, cfg Config) (func() (*pgxpool.Pool, error), error) {
	return prepareRuntimePool(ctx, owner, owner+"_reader", readPrimary, cfg)
}

func CheckReaderAccess(ctx context.Context, pool *pgxpool.Pool, projection string) error {
	return CheckAccess(ctx, pool, `SELECT current_user = current_database() || '_reader'
		AND EXISTS (
			SELECT FROM pg_catalog.pg_class
			WHERE relnamespace = 'app'::regnamespace AND relname::text = $1 AND relkind = 'v'
				AND relowner = (current_database() || '_migrator')::regrole
				AND has_table_privilege(oid, 'SELECT'))
		AND NOT EXISTS (
			SELECT FROM pg_catalog.pg_class
			WHERE relnamespace = 'app'::regnamespace
				AND relkind IN ('r','p','v','m','f','S')
				AND CASE WHEN relkind = 'S' THEN has_sequence_privilege(oid, 'USAGE,SELECT,UPDATE')
					ELSE has_table_privilege(oid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN,SELECT WITH GRANT OPTION')
						OR has_any_column_privilege(oid, 'INSERT,UPDATE,REFERENCES,SELECT WITH GRANT OPTION')
						OR (relname::text <> $1 AND has_any_column_privilege(oid, 'SELECT'))
					END)
		AND NOT EXISTS (
			SELECT FROM pg_catalog.pg_proc WHERE pronamespace = 'app'::regnamespace
				AND has_function_privilege(oid, 'EXECUTE'))`, projection)
}
