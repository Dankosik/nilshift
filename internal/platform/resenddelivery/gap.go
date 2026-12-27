package resenddelivery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
)

func Reconcile(ctx context.Context, pool *pgxpool.Pool, tracker Tracker, gap ingest.Gap, deliveryID string) (Decision, error) {
	if tracker.Recipients == nil {
		return Decision{}, ErrUnconfirmed
	}
	if err := gap.Check(ctx, pool, tracker.Recipients.SourceID()); err != nil {
		return Decision{}, err
	}
	var emailID, hold string
	var confirmed bool
	err := pool.QueryRow(ctx, `SELECT coalesce(b.email_id,''),coalesce(a.hold_reason,''),f.delivery_id IS NOT NULL
		FROM app.resend_attempts a LEFT JOIN app.resend_bindings b USING(delivery_id)
		LEFT JOIN app.mail_delivered f USING(delivery_id)
		WHERE a.source_id=$1 AND a.delivery_id=$2 AND a.authorized_at<$3`,
		gap.SourceID, deliveryID, gap.End).Scan(&emailID, &hold, &confirmed)
	if errors.Is(err, pgx.ErrNoRows) {
		return Decision{}, ErrUnconfirmed
	}
	if err != nil {
		return Decision{}, err
	}
	if hold != "" {
		return Decision{Outcome: Blocked, DeliveryID: deliveryID, Reason: hold}, nil
	}
	if confirmed {
		return Decision{Outcome: AlreadyApplied, DeliveryID: deliveryID}, nil
	}
	observation, err := tracker.PrepareStatus(ctx, deliveryID, emailID)
	if err != nil {
		return Decision{}, err
	}
	var decision Decision
	err = postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		var err error
		decision, err = observation.Apply(ctx, tx)
		return err
	})
	if err != nil {
		return Decision{}, err
	}
	return decision, nil
}
