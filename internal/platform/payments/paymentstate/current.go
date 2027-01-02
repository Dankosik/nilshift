package paymentstate

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const (
	termsSQL = `SELECT reservation_id::text, COALESCE(order_id::text, ''), amount_minor, currency`
	ownedSQL = ` FROM app.payments WHERE payment_id = $1 AND tenant_id = $2 AND principal_id = $3`
	// OwnedTermsSQL selects reservation, order, amount, and currency for an owned payment ($1=payment_id, $2=tenant_id, $3=principal_id).
	OwnedTermsSQL = termsSQL + ownedSQL
	currentSQL    = termsSQL + `, status, last_error_code IS NOT DISTINCT FROM $4, created_at, finalized_at` + ownedSQL

	ownerStatusUnderReview = "under_review"
)

// RowQuerier abstracts single-row PostgreSQL queries over *pgx.Conn,
// *pgxpool.Pool, or pgx.Tx.
type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// CheckCurrentAccess verifies SELECT access on the columns read by Current.
func CheckCurrentAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return postgres.ErrTarget
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := pool.Exec(ctx, currentSQL+" LIMIT 0", nil, nil, nil, nil)
	return err
}

// Reference identifies a payment together with its owning tenant and principal
// UUIDs.
type Reference struct {
	PaymentID   string
	TenantID    string
	PrincipalID string
}

func (ref Reference) valid() bool {
	return strict.ValidUUID(ref.PaymentID) &&
		strict.ValidUUID(ref.TenantID) &&
		strict.ValidUUID(ref.PrincipalID)
}

// Payment holds the current terms, timestamps, and owner-visible status of a
// payment row.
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

// Current loads the payment identified by ref, returning pgx.ErrNoRows if any
// UUID is invalid or no matching owned row exists, and postgres.ErrTarget if db
// is nil.
func Current(ctx context.Context, db RowQuerier, ref Reference) (Payment, error) {
	if !ref.valid() {
		return Payment{}, pgx.ErrNoRows
	}
	if db == nil {
		return Payment{}, postgres.ErrTarget
	}
	var p Payment
	err := db.QueryRow(ctx, currentSQL,
		ref.PaymentID, ref.TenantID, ref.PrincipalID, ReviewCode,
	).Scan(
		&p.ReservationID,
		&p.OrderID,
		&p.AmountMinor,
		&p.Currency,
		&p.status,
		&p.underReview,
		&p.CreatedAt,
		&p.FinalizedAt,
	)
	if err != nil {
		return Payment{}, err
	}
	return p, nil
}

// OwnerStatus maps internal payment state into the caller-facing status string:
// uncertain and processing map to "processing" unless marked for review, which
// returns "under_review".
func (p Payment) OwnerStatus() string {
	switch p.status {
	case StatusPending, StatusSucceeded, StatusDeclined:
		return string(p.status)
	case StatusUncertain, StatusProcessing:
		if !p.underReview {
			return string(StatusProcessing)
		}
	}
	return ownerStatusUnderReview
}
