package svc

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
)

type ServiceContext struct {
	DB       postgres.Operation
	MaxBytes int64
}

func New(pool *pgxpool.Pool, maxBytes, timeoutMillis int64) (*ServiceContext, error) {
	db, err := postgres.DefaultWriteBudget().Bind(timeoutMillis, postgres.Observer{Pool: pool, Message: "browser confirmation postgres"})
	if err != nil {
		return nil, err
	}
	return &ServiceContext{DB: db, MaxBytes: maxBytes}, nil
}

const readyQuery = `SELECT has_table_privilege('employees', 'SELECT')
	AND has_table_privilege('confirmations', 'INSERT')
	AND has_column_privilege('confirmations', 'account_id', 'INSERT')
	AND has_column_privilege('confirmations', 'value', 'INSERT')
	AND NOT EXISTS (SELECT account_id, issuer, subject FROM employees WHERE false)`

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.CheckAccess(ctx, pool, readyQuery)
}

func Employees(pool *pgxpool.Pool) browser.Accounts {
	return func(ctx context.Context, q browser.AccountQuery) (uuid.UUID, error) {
		var id uuid.UUID
		err := pool.QueryRow(ctx, "SELECT account_id FROM employees WHERE issuer = $1 AND subject = $2", q.Issuer, q.Subject).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil(), browser.ErrForbidden
		}
		return id, err
	}
}
