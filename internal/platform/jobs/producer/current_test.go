package producer_test

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/service/strict"
)

type Card struct {
	EstimateID  string `json:"estimate_id"`
	Revision    int64  `json:"revision"`
	AmountMinor int64  `json:"amount_minor"`
	Approved    bool   `json:"approved"`
}

func checkRead(employee Employee, id string) error {
	if !employee.Valid() {
		return command.ErrDenied
	}
	if !strict.ValidUUID(id) {
		return command.ErrInvalid
	}
	return nil
}

func (s Service) Current(parent context.Context, employee Employee, id string) (Card, error) {
	if err := checkRead(employee, id); err != nil {
		return Card{}, err
	}
	return s.db.Read(parent, "current", 450*time.Millisecond, func(ctx context.Context, conn *pgx.Conn) (Card, error) {
		return current(ctx, conn, employee, id)
	})
}

func CurrentTx(ctx context.Context, tx pgx.Tx, employee Employee, id string) (Card, error) {
	if err := checkRead(employee, id); err != nil {
		return Card{}, err
	}
	return current(ctx, tx, employee, id)
}

func current(ctx context.Context, q idempotency.RowQuerier, employee Employee, id string) (Card, error) {
	card := Card{EstimateID: id}
	err := q.QueryRow(ctx, `SELECT e.revision, e.amount_minor,
  EXISTS (SELECT FROM app.estimate_approvals a
   WHERE a.tenant_id = e.tenant_id AND a.estimate_id = e.id AND a.revision = e.revision)
  FROM app.estimates e
  JOIN app.estimate_access g ON g.tenant_id = e.tenant_id AND g.estimate_id = e.id
  WHERE e.tenant_id = $1 AND g.employee_id = $2 AND e.id = $3`,
		employee.TenantID, employee.ID, id).Scan(&card.Revision, &card.AmountMinor, &card.Approved)
	if errors.Is(err, pgx.ErrNoRows) {
		return Card{}, command.ErrDenied
	}
	if err != nil {
		return Card{}, err
	}
	return card, nil
}
