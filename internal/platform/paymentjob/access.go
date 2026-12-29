package payenqueue

import (
	"cmp"
	"context"
	"time"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
)

const paymentSchemaSQL = `WITH required(rel, col, kind) AS (VALUES
		('app.payments'::regclass, 'payment_id', 'uuid'::regtype),
		('app.payments'::regclass, 'tenant_id', 'uuid'::regtype),
		('app.payments'::regclass, 'principal_id', 'uuid'::regtype),
		('app.payments'::regclass, 'reservation_id', 'uuid'::regtype),
		('app.payments'::regclass, 'order_id', 'uuid'::regtype),
		('app.payments'::regclass, 'currency', 'text'::regtype),
		('app.payments'::regclass, 'payment_token', 'text'::regtype),
		('app.payments'::regclass, 'status', 'text'::regtype),
		('app.payments'::regclass, 'last_error_code', 'text'::regtype),
		('app.payments'::regclass, 'amount_minor', 'bigint'::regtype),
		('app.payments'::regclass, 'pay_by', 'timestamptz'::regtype),
		('app.payments'::regclass, 'created_at', 'timestamptz'::regtype),
		('app.payments'::regclass, 'finalized_at', 'timestamptz'::regtype)
	)
	SELECT ` + paymentstate.InitialPaymentDefaultsSQL + ` AND count(*) = (SELECT count(*) FROM required) FROM pg_catalog.pg_attribute
		WHERE NOT attisdropped AND (
			(attrelid = 'app.payments'::regclass AND attname IN ('payment_token','last_error_code','finalized_at'))
			OR EXISTS (
				SELECT FROM pg_catalog.pg_constraint
				WHERE conrelid = attrelid AND conkey = ARRAY[attnum]
					AND contype = 'n' AND conenforced AND convalidated
			)
		) AND EXISTS (
			SELECT FROM required WHERE rel = attrelid AND col = attname AND kind = atttypid
		) AND EXISTS (
			SELECT FROM pg_catalog.pg_index i
			WHERE i.indrelid='app.payments'::regclass
			AND i.indexrelid=to_regclass('app.payments_reservation_unique_idx')
			AND i.indisunique AND i.indisvalid AND i.indimmediate AND i.indpred IS NULL
			AND i.indnkeyatts=2
			AND pg_get_indexdef(i.indexrelid, 1, false)='tenant_id'
			AND pg_get_indexdef(i.indexrelid, 2, false)='reservation_id'
		)`

func (p *Producer) CheckSchema(ctx context.Context, db postgres.Operation) error {
	if !p.Valid() || db.Pool == nil {
		return postgres.ErrTarget
	}
	start := time.Now()
	err := postgres.CheckAccess(ctx, db.Pool, paymentSchemaSQL)
	if err == nil {
		err = command.CheckSchema(ctx, db.Pool)
	}
	err = cmp.Or(ctx.Err(), err)
	_ = db.Observe(ctx, "schema", start, err)
	if err == nil {
		return nil
	}
	return postgres.RequiredAccessError(ctx, err)
}

func (p *Producer) CheckCommandAccess(ctx context.Context, db postgres.Operation) error {
	if !p.Valid() || db.Pool == nil {
		return postgres.ErrTarget
	}
	start := time.Now()
	err := p.probeCommandAccess(ctx, db)
	err = cmp.Or(ctx.Err(), err)
	_ = db.Observe(ctx, "ready", start, err)
	if err != nil {
		return cmp.Or(ctx.Err(), postgres.ErrTarget)
	}
	return nil
}

func (p *Producer) probeCommandAccess(ctx context.Context, db postgres.Operation) error {
	if err := p.CheckAccess(ctx, db.Pool); err != nil {
		return err
	}
	if err := paymentstate.CheckCurrentAccess(ctx, db.Pool); err != nil {
		return err
	}
	return command.CheckAccess(ctx, db.Pool)
}
