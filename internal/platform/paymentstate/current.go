package paymentstate

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/service/strict"
)

const (
	termsSQL      = `SELECT reservation_id::text, COALESCE(order_id::text,''), amount_minor, currency`
	ownedSQL      = ` FROM app.payments WHERE payment_id=$1 AND tenant_id=$2 AND principal_id=$3`
	OwnedTermsSQL = termsSQL + ownedSQL
	currentSQL    = termsSQL + `, status, last_error_code IS NOT DISTINCT FROM $4, created_at, finalized_at` + ownedSQL
)

func CheckCurrentAccess(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, currentSQL+" LIMIT 0", nil, nil, nil, nil)
	return err
}

type Reference struct {
	PaymentID   string
	TenantID    string
	PrincipalID string
}

type Payment struct {
	ReservationID string
	OrderID       string
	AmountMinor   int64
	Currency      string
	status        Status
	underReview   bool
	CreatedAt     time.Time
	FinalizedAt   *time.Time
}

func Current(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, ref Reference,
) (Payment, error) {
	if !strict.ValidUUID(ref.PaymentID) || !strict.ValidUUID(ref.TenantID) || !strict.ValidUUID(ref.PrincipalID) {
		return Payment{}, pgx.ErrNoRows
	}
	var p Payment
	err := db.QueryRow(ctx, currentSQL,
		ref.PaymentID, ref.TenantID, ref.PrincipalID, ReviewCode).Scan(
		&p.ReservationID, &p.OrderID, &p.AmountMinor, &p.Currency, &p.status, &p.underReview, &p.CreatedAt, &p.FinalizedAt)
	if err != nil {
		return Payment{}, err
	}
	return p, nil
}

func (p Payment) OwnerStatus() string {
	switch p.status {
	case StatusPending, StatusSucceeded, StatusDeclined:
		return string(p.status)
	case StatusUncertain, StatusProcessing:
		if !p.underReview {
			return string(StatusProcessing)
		}
	}
	return "under_review"
}
