package svc

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

type EnqueueTx = func(context.Context, pgx.Tx, string) error

type Reservations struct {
	Pool    *pgxpool.Pool
	enqueue EnqueueTx
}

type Delivery struct {
	Attach func(*proc.Scope, *pgxpool.Pool) (EnqueueTx, error)
}

func NewReservations(extra *proc.Scope, pool *pgxpool.Pool, delivery *Delivery) (Reservations, error) {
	if pool == nil {
		return Reservations{}, proc.ErrRegistration
	}
	if delivery == nil {
		return Reservations{Pool: pool}, nil
	}
	if delivery.Attach == nil {
		return Reservations{}, proc.ErrRegistration
	}
	enqueue, err := delivery.Attach(extra, pool)
	if err != nil {
		return Reservations{}, err
	}
	if enqueue == nil {
		return Reservations{}, proc.ErrRegistration
	}
	return Reservations{Pool: pool, enqueue: enqueue}, nil
}

const reservationSchemaSQL = `SELECT NOT EXISTS (
	SELECT FROM (VALUES
		('customers', 'account_id', 'uuid'),
		('customers', 'issuer', 'text'),
		('customers', 'subject', 'text'),
		('office_staff', 'customer_id', 'uuid'),
		('office_staff', 'office', 'text'),
		('office_staff', 'rooms', 'text[]'),
		('office_staff', 'manages', 'text[]'),
		('reservations', 'reservation_id', 'uuid'),
		('reservations', 'customer_id', 'uuid'),
		('reservations', 'office', 'text'),
		('reservations', 'room', 'text'),
		('reservations', 'request_key', 'uuid')
	) AS required(rel, col, kind)
	LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = required.rel::regclass
		AND a.attname = required.col AND a.atttypid = required.kind::regtype AND NOT a.attisdropped
	LEFT JOIN pg_catalog.pg_constraint n ON n.conrelid = a.attrelid AND n.conkey = ARRAY[a.attnum]
		AND n.contype = 'n' AND n.conenforced AND n.convalidated
	WHERE n.oid IS NULL OR (required.col = 'reservation_id' AND NOT a.atthasdef)
)`

func (s Reservations) CheckSchema(ctx context.Context) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, s.Pool, reservationSchemaSQL)
	if err == nil {
		_, err = s.Pool.Exec(ctx, "EXPLAIN "+insertReservationSQL, nil, nil, nil, nil)
	}
	return targetAccessError(bookingDB(s.Pool).Observe(ctx, "schema", start, err))
}

func (s Reservations) CheckAccess(ctx context.Context) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, s.Pool, `SELECT `+postgres.WritableSQL+`
		AND has_column_privilege('reservations', 'customer_id', 'INSERT')
		AND has_column_privilege('reservations', 'office', 'INSERT')
		AND has_column_privilege('reservations', 'request_key', 'INSERT')
		AND has_column_privilege('reservations', 'room', 'INSERT')
		AND NOT EXISTS (`+ReservationProjection+` FOR UPDATE OF m)`)
	return targetAccessError(bookingDB(s.Pool).Observe(ctx, "ready", start, err))
}

func targetAccessError(err error) error {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case pgerrcode.InsufficientPrivilege, pgerrcode.ReadOnlySQLTransaction, pgerrcode.InvalidColumnReference,
			pgerrcode.UndefinedColumn, pgerrcode.UndefinedObject, pgerrcode.UndefinedFunction, pgerrcode.UndefinedTable:
			return postgres.ErrTarget
		}
	}
	return err
}

type ServiceContext struct {
	Reservations
	MaxBytes int64
	Customer func(context.Context) (uuid.UUID, error)
}

func CustomerID(parent context.Context, pool *pgxpool.Pool, issuer, subject string) (uuid.UUID, error) {
	return queryRow[uuid.UUID](parent, pool, "SELECT account_id FROM customers WHERE issuer = $1 AND subject = $2", issuer, subject)
}

const ReservationProjection = `SELECT c.account_id, c.issuer, c.subject,
	m.customer_id, m.office, m.rooms, m.manages,
	r.reservation_id, r.customer_id, r.office, r.room, r.request_key
	FROM customers c CROSS JOIN office_staff m CROSS JOIN reservations r LIMIT 0`
