package mailjob

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

var ErrDeliveryConflict = fmt.Errorf("mail delivery conflict: %w", postgres.ErrTarget)

func Attach[T any](extra *proc.Scope, pool *pgxpool.Pool, spec func(T, time.Time) mailenqueue.Spec) (func(context.Context, pgx.Tx, T) error, error) {
	if pool == nil || spec == nil {
		return nil, proc.ErrRegistration
	}
	db := postgres.Observer{Pool: pool, Message: "mail producer"}
	client, err := producer.AttachWithAccess(extra, db, "delivery", mailenqueue.DeliveryAccess)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, input T) error {
		created, err := mailenqueue.RecordTx(ctx, tx, client, spec(input, time.Now().UTC()))
		if err != nil {
			return err
		}
		if !created {
			return ErrDeliveryConflict
		}
		return nil
	}, nil
}
