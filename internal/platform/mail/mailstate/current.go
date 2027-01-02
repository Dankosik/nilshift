// Package mailstate reads current email delivery status projections from
// app.mail_status.
package mailstate

import (
	"context"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

// Status is the lifecycle state of an app.mail_deliveries record.
type Status string

const (
	// Pending indicates the delivery has not yet reached a terminal outcome.
	Pending Status = "pending"
	// Sent indicates the provider accepted the email.
	Sent Status = "sent"
	// Cancelled indicates the delivery was cancelled before sending (for example, expired or revoked).
	Cancelled Status = "cancelled"
	// Failed indicates the delivery failed permanently.
	Failed Status = "failed"
)

// Result summarizes the current delivery state and provider webhook evidence
// from app.mail_status.
type Result struct {
	Status      Status
	Accepted    bool
	Delivered   bool
	DeliveredAt *time.Time
	UnderReview bool
}

// RowQuerier is the minimal single-row query interface satisfied by pgx.Tx and
// *pgxpool.Pool.
type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

const currentSQL = `SELECT status, accepted, delivered, delivered_at, under_review
	FROM app.mail_status WHERE delivery_key=$1`

// CheckAccess verifies SELECT privilege on app.mail_status, returning
// postgres.ErrTarget when pool is nil or required schema/privilege checks fail.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return postgres.ErrTarget
	}
	_, err := pool.Exec(ctx, currentSQL+" LIMIT 0", nil)
	return postgres.RequiredAccessError(ctx, err)
}

// Current loads the projected delivery status for deliveryKey from
// app.mail_status, returning pgx.ErrNoRows if unknown or postgres.ErrTarget if
// db is nil.
func Current(ctx context.Context, db RowQuerier, deliveryKey string) (Result, error) {
	if isNilQuerier(db) {
		return Result{}, postgres.ErrTarget
	}
	var r Result
	err := db.QueryRow(ctx, currentSQL, deliveryKey).Scan(
		&r.Status, &r.Accepted, &r.Delivered, &r.DeliveredAt, &r.UnderReview)
	if err != nil {
		return Result{}, err
	}
	return r, nil
}

func isNilQuerier(db RowQuerier) bool {
	if db == nil {
		return true
	}
	v := reflect.ValueOf(db)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
