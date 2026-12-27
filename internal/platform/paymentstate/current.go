package paymentstate

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

const ReadAccessSQL = `(SELECT bool_and(has_column_privilege('app.payments', col, 'SELECT'))
 FROM unnest(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
 'amount_minor','currency','pay_by','status','last_error_code','created_at','finalized_at']) AS col)`

type Payment struct {
	ReservationID string
	OrderID       string
	AmountMinor   int64
	Currency      string
	Status        Status
	UnderReview   bool
	CreatedAt     time.Time
	FinalizedAt   *time.Time
}

func Current(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, paymentID, tenantID, principalID string,
) (Payment, error) {
	var p Payment
	err := db.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text,''), amount_minor, currency, status,
 last_error_code IS NOT DISTINCT FROM $4, created_at, finalized_at
 FROM app.payments WHERE payment_id=$1 AND tenant_id=$2 AND principal_id=$3`,
		paymentID, tenantID, principalID, ReviewCode).Scan(
		&p.ReservationID, &p.OrderID, &p.AmountMinor, &p.Currency, &p.Status, &p.UnderReview, &p.CreatedAt, &p.FinalizedAt)
	if err != nil {
		return Payment{}, err
	}
	return p, nil
}

func (p Payment) OwnerStatus() string {
	switch p.Status {
	case StatusPending, StatusSucceeded, StatusDeclined:
		return string(p.Status)
	case StatusUncertain, StatusProcessing:
		if !p.UnderReview {
			return string(StatusProcessing)
		}
	}
	return "under_review"
}
