package rentals

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/mail/mailworker"
)

const recipient = "desk@example.test"

func ready(rentalID string, now time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey: "ready/" + rentalID, SourceKind: "rental", SourceID: rentalID,
		Template: mail.TemplateRef{Name: "ready", Version: 1}, SendBy: now.Add(time.Hour),
	}
}

var letters = resenddelivery.Local{
	CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error { return ctx.Err() },
	PrepareTx: func(_ context.Context, _ pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Ready(recipient, mailtemplate.Rendered{
			Subject: "Ready for collection", Text: "Your tool is ready. Reference " + d.SourceID,
			HTML: "<p>Your tool is ready for collection.</p>",
		}), nil
	},
	OnDeliveredTx: func(ctx context.Context, tx pgx.Tx, fact resenddelivery.Delivered) error {
		_, err := tx.Exec(ctx, "INSERT INTO app.pickup (rental_id, started_at) VALUES ($1, $2)", fact.SourceID, fact.DeliveredAt)
		return err
	},
}
