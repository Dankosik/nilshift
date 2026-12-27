package stock

import (
	"context"
	"time"

	"example.com/backend/internal/platform/postgres"
)

const accessProjectionSQL = `SELECT i.tenant_id, i.sku, i.available,
	r.tenant_id, r.reservation_id, r.order_id, r.principal_id, r.request_key, r.sku, r.quantity, r.created_at,
	d.tenant_id, d.reservation_id, d.principal_id, d.request_key, d.outcome, d.reason, d.evidence_ref, d.decided_at
	FROM app.stock_item i
	CROSS JOIN app.stock_reservation r
	CROSS JOIN app.stock_reservation_decision d
	LIMIT 0`

const DecisionInsertAccessSQL = `has_column_privilege('app.stock_reservation_decision', 'tenant_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'reservation_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'principal_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'request_key', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'outcome', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'reason', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'evidence_ref', 'INSERT')`

const stockSchemaSQL = `WITH required(rel, col, kind) AS (VALUES
		('app.stock_item'::regclass, 'tenant_id', 'uuid'::regtype),
		('app.stock_item'::regclass, 'sku', 'text'::regtype),
		('app.stock_item'::regclass, 'available', 'bigint'::regtype),
		('app.stock_reservation'::regclass, 'tenant_id', 'uuid'::regtype),
		('app.stock_reservation'::regclass, 'reservation_id', 'uuid'::regtype),
		('app.stock_reservation'::regclass, 'order_id', 'uuid'::regtype),
		('app.stock_reservation'::regclass, 'principal_id', 'uuid'::regtype),
		('app.stock_reservation'::regclass, 'request_key', 'uuid'::regtype),
		('app.stock_reservation'::regclass, 'sku', 'text'::regtype),
		('app.stock_reservation'::regclass, 'quantity', 'bigint'::regtype),
		('app.stock_reservation'::regclass, 'created_at', 'timestamptz'::regtype),
		('app.stock_reservation_decision'::regclass, 'tenant_id', 'uuid'::regtype),
		('app.stock_reservation_decision'::regclass, 'reservation_id', 'uuid'::regtype),
		('app.stock_reservation_decision'::regclass, 'principal_id', 'uuid'::regtype),
		('app.stock_reservation_decision'::regclass, 'request_key', 'uuid'::regtype),
		('app.stock_reservation_decision'::regclass, 'outcome', 'text'::regtype),
		('app.stock_reservation_decision'::regclass, 'reason', 'text'::regtype),
		('app.stock_reservation_decision'::regclass, 'evidence_ref', 'text'::regtype),
		('app.stock_reservation_decision'::regclass, 'decided_at', 'timestamptz'::regtype)
	)
	SELECT count(*) = (SELECT count(*) FROM required) FROM pg_catalog.pg_attribute
		WHERE NOT attisdropped AND EXISTS (
			SELECT FROM pg_catalog.pg_constraint
			WHERE conrelid = attrelid AND conkey = ARRAY[attnum]
				AND contype = 'n' AND conenforced AND convalidated
		) AND EXISTS (
			SELECT FROM required WHERE rel = attrelid AND col = attname AND kind = atttypid
		)`

func (s Store) CheckStartup(ctx context.Context) error {
	if s.DB == nil {
		return postgres.ErrTarget
	}
	start := time.Now()
	err := postgres.CheckAccess(ctx, s.DB, stockSchemaSQL)
	if err := s.db().Observe(ctx, "schema", start, err); err != nil {
		return err
	}
	return s.checkAccess(ctx)
}

func (s Store) Ready(ctx context.Context) bool {
	return s.DB != nil && s.checkAccess(ctx) == nil
}

func (s Store) checkAccess(ctx context.Context) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, s.DB, `SELECT `+postgres.WritableSQL+`
		AND NOT EXISTS (`+accessProjectionSQL+`)
		AND has_column_privilege('app.stock_item', 'available', 'UPDATE')
		AND has_column_privilege('app.stock_reservation', 'tenant_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'reservation_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'order_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'principal_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'request_key', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'sku', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'quantity', 'INSERT')
		AND `+DecisionInsertAccessSQL)
	return s.db().Observe(ctx, "ready", start, err)
}
