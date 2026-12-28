package mailstate

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Status string

const (
	Pending   Status = "pending"
	Sent      Status = "sent"
	Cancelled Status = "cancelled"
	Failed    Status = "failed"
)

type Result struct {
	Status      Status
	Accepted    bool
	Delivered   bool
	DeliveredAt *time.Time
	UnderReview bool
}

const currentSQL = `SELECT status, accepted, delivered, delivered_at, under_review
	FROM app.mail_status WHERE delivery_key=$1`

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, currentSQL+" LIMIT 0", nil)
	return err
}

func Current(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, deliveryKey string,
) (Result, error) {
	var r Result
	err := db.QueryRow(ctx, currentSQL, deliveryKey).Scan(
		&r.Status, &r.Accepted, &r.Delivered, &r.DeliveredAt, &r.UnderReview)
	if err != nil {
		return Result{}, err
	}
	return r, nil
}
