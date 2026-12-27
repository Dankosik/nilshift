package site

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/browserapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func customers(pool *pgxpool.Pool) browser.Accounts {
	return func(ctx context.Context, q browser.AccountQuery) (uuid.UUID, error) {
		if q.Provision {
			_, err := pool.Exec(ctx, `INSERT INTO customers (issuer, subject) VALUES ($1, $2)
				ON CONFLICT (issuer, subject) DO NOTHING`, q.Issuer, q.Subject)
			if err != nil {
				return uuid.Nil(), err
			}
		}
		id, err := svc.CustomerID(ctx, pool, q.Issuer, q.Subject)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil(), browser.ErrForbidden
		}
		return id, err
	}
}

func New(c service.LocalConfig, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	site := browserapi.Site{Accounts: customers, CheckAccess: checkAccess, Mount: mount}
	return site.Local(c, cfg, trust, pool)
}

func mount(mux *http.ServeMux, pool *pgxpool.Pool, _ service.Server) error {
	svcCtx := &svc.ServiceContext{Pool: pool, Customer: func(ctx context.Context) (uuid.UUID, error) {
		id, ok := browser.AccountID(ctx)
		if !ok {
			return uuid.Nil(), identity.ErrInvalid
		}
		return id, nil
	}}
	mux.HandleFunc("GET /v1/reservations/{id}", handler.GetReservationHandler(svcCtx))
	mux.HandleFunc("GET /v1/reservations/count", handler.CountHandler(svcCtx))
	return nil
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.CheckAccess(ctx, pool, `SELECT has_column_privilege('customers', 'issuer', 'INSERT')
		AND has_column_privilege('customers', 'subject', 'INSERT')
		AND NOT EXISTS (`+svc.ReservationProjection+`)`)
}
