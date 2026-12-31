package svc

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/postgres"
)

const (
	OperationReserve   = "booking.reserve"
	unnamedOfficeScope = "\x00"
	readTimeout        = 450 * time.Millisecond
)

var (
	ErrRoomDenied = errors.New("room access denied")
	ErrOccupied   = errors.New("room occupied")
)

type Staff struct {
	ID     uuid.UUID
	Office string
}

const visibleReservationSQL = `FROM reservations r JOIN office_staff m USING (office)
	WHERE m.customer_id = $1 AND m.office = $2 AND
	((r.customer_id = $1 AND r.room = ANY(m.rooms)) OR r.room = ANY(m.manages))`

const ownReservationsSQL = visibleReservationSQL + " AND r.customer_id = $1"

func Writes() postgres.WriteBudget {
	return postgres.DefaultWriteBudget()
}

func bookingDB(pool *pgxpool.Pool) postgres.Operation {
	return Writes().Operation(postgres.Observer{Pool: pool, Message: "booking postgres", MapError: mapBookingError})
}

func mapBookingError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, ErrRoomDenied):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: err}
	case errors.Is(err, ErrOccupied):
		return postgres.Result{Outcome: "conflict", Cause: "occupied", Err: err}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: err}
	case errors.Is(err, pgx.ErrNoRows):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: err}
	}
	_, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
}

func queryRow[T any](parent context.Context, pool *pgxpool.Pool, sql string, args ...any) (T, error) {
	return bookingDB(pool).Read(parent, "read", readTimeout, func(ctx context.Context, conn *pgx.Conn) (T, error) {
		var value T
		err := conn.QueryRow(ctx, sql, args...).Scan(&value)
		return value, err
	})
}

func accessRow[T any](ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) (T, error) {
	value, err := queryRow[T](ctx, pool, sql, args...)
	if err != nil && ctx.Err() == nil {
		switch kind, _ := postgres.Classify(ctx, err); kind {
		case postgres.Timeout:
			identity.RecordAuthSourceError(ctx, identity.AuthSourceTimeout)
		case postgres.Unavailable, postgres.Target:
			identity.RecordAuthSourceError(ctx, identity.AuthSourceUnavailable)
		case postgres.Other, postgres.Canceled, postgres.UniqueViolation:
		}
	}
	return value, err
}

func (s Reservations) OfficeStaff(parent context.Context, customerID uuid.UUID) (Staff, error) {
	office, err := accessRow[string](parent, s.Pool, "SELECT office FROM office_staff WHERE customer_id = $1", customerID)
	if err != nil {
		return Staff{}, err
	}
	return Staff{ID: customerID, Office: office}, nil
}

func (s Reservations) GetReservation(parent context.Context, member Staff, reservationID uuid.UUID) (string, error) {
	return queryRow[string](parent, s.Pool, "SELECT r.room "+visibleReservationSQL+" AND r.reservation_id = $3",
		member.ID, member.Office, reservationID)
}

func (s Reservations) CountReservations(parent context.Context, member Staff) (int64, error) {
	return queryRow[int64](parent, s.Pool, "SELECT count(*) "+ownReservationsSQL,
		member.ID, member.Office)
}

type Reservation struct {
	ID   uuid.UUID
	Room string
}

func (s Reservations) ListReservations(parent context.Context, member Staff, after *uuid.UUID, limit int) ([]Reservation, error) {
	query := "SELECT r.reservation_id, r.room " + ownReservationsSQL
	args := []any{member.ID, member.Office, limit}
	if after != nil {
		query += " AND r.reservation_id > $4::uuid"
		args = append(args, *after)
	}
	query += " ORDER BY r.reservation_id ASC LIMIT $3"

	return bookingDB(s.Pool).Read(parent, "read", readTimeout, func(ctx context.Context, conn *pgx.Conn) ([]Reservation, error) {
		rows, err := conn.Query(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowToStructByPos[Reservation])
	})
}

type ReserveInput struct {
	Room string
}

const insertReservationSQL = `INSERT INTO reservations (customer_id, office, request_key, room)
	VALUES ($1, $2, $3, $4) ON CONFLICT (office, room) DO NOTHING RETURNING reservation_id`

func lockRoomAccess(ctx context.Context, tx pgx.Tx, member Staff, room string) ([]string, error) {
	var rooms []string
	err := tx.QueryRow(ctx, `SELECT rooms FROM office_staff
		WHERE customer_id = $1 AND office = $2 FOR UPDATE`, member.ID, member.Office).Scan(&rooms)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRoomDenied
	}
	if err != nil {
		return nil, err
	}
	if !slices.Contains(rooms, room) {
		return nil, ErrRoomDenied
	}
	return rooms, nil
}

func (s Reservations) Reserve(parent context.Context, member Staff, key string, input ReserveInput) (string, error) {
	id, _, err := command.RunHistory(parent, bookingDB(s.Pool), command.History[string]{
		Scope: idempotency.Scope{
			TenantID: cmp.Or(member.Office, unnamedOfficeScope), PrincipalID: member.ID.String(),
			Operation: OperationReserve, Key: key,
		},
		Observation: command.Observation{LogMessage: "reserve room", Denied: []error{ErrRoomDenied}},
		DecideTx: func(ctx context.Context, tx pgx.Tx) (string, postgres.Decision, error) {
			rooms, err := lockRoomAccess(ctx, tx, member, input.Room)
			if err != nil {
				return "", 0, err
			}
			var id, original string
			err = tx.QueryRow(ctx, `SELECT reservation_id, room FROM reservations
			WHERE customer_id = $1 AND office = $2 AND request_key = $3`, member.ID, member.Office, key).Scan(&id, &original)
			if err == nil {
				if !slices.Contains(rooms, original) {
					return "", 0, ErrRoomDenied
				}
				if original != input.Room {
					return "", 0, idempotency.ErrMismatch
				}
				return id, postgres.ReturnExisting, nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return "", 0, err
			}
			err = tx.QueryRow(ctx, insertReservationSQL,
				member.ID, member.Office, key, input.Room).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				return "", 0, ErrOccupied
			}
			if err != nil {
				return "", 0, err
			}
			if s.enqueue != nil {
				if err := s.enqueue(ctx, tx, id); err != nil {
					return "", 0, command.Required(err)
				}
			}
			return id, postgres.CommitChanges, nil
		},
	})
	return id, err
}
