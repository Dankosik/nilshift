package payenqueue

import (
	"cmp"
	"context"
	"time"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
)

const paymentSchemaSQL = `WITH required(col, kind) AS (VALUES
		('payment_id', 'uuid'::regtype),
		('tenant_id', 'uuid'::regtype),
		('principal_id', 'uuid'::regtype),
		('reservation_id', 'uuid'::regtype),
		('order_id', 'uuid'::regtype),
		('currency', 'text'::regtype),
		('payment_token', 'text'::regtype),
		('status', 'text'::regtype),
		('last_error_code', 'text'::regtype),
		('amount_minor', 'bigint'::regtype),
		('pay_by', 'timestamptz'::regtype),
		('created_at', 'timestamptz'::regtype),
		('finalized_at', 'timestamptz'::regtype)
	)
	SELECT ` + paymentstate.AcceptanceChecksSQL + `
		AND count(*) = (SELECT count(*) FROM required)
	FROM pg_catalog.pg_attribute a
	JOIN required r ON r.col = a.attname AND r.kind = a.atttypid
	WHERE a.attrelid = 'app.payments'::regclass AND NOT a.attisdropped
		AND (a.attname IN ('payment_token','last_error_code','finalized_at')
			OR EXISTS (
				SELECT FROM pg_catalog.pg_constraint
				WHERE conrelid = a.attrelid AND conkey = ARRAY[a.attnum]
					AND contype = 'n' AND conenforced AND convalidated
			)
		)`

// CheckSchema verifies app.payments columns, defaults, NOT NULL constraints,
// reservation uniqueness index, and idempotency receipt schema on db.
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

// CheckCommandAccess verifies runtime producer, payment-read, and idempotency
// command privileges on db.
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
