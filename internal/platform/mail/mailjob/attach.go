// Package mailjob attaches a transactional mail delivery enqueuer and its
// producer access checks to a process scope.
package mailjob

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

// ErrDeliveryConflict wraps postgres.ErrTarget when a newly expected mail
// delivery collides with an existing delivery_key.
var ErrDeliveryConflict = fmt.Errorf("mail delivery conflict: %w", postgres.ErrTarget)

// Attach registers River and app.mail_deliveries producer access checks on
// extra and returns a function that records a mail delivery inside a
// caller-owned transaction. It maps mailenqueue.ErrNotCreated to
// ErrDeliveryConflict.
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
		err := mailenqueue.RecordTx(ctx, tx, client, spec(input, time.Now().UTC()))
		if errors.Is(err, mailenqueue.ErrNotCreated) {
			return ErrDeliveryConflict
		}
		return err
	}, nil
}
