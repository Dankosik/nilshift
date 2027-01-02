package producer

import (
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailjob"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/integration/booking/internal/svc"
	"example.com/backend/tests/integration/booking/jobs/intent"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (svc.EnqueueTx, error) {
	return mailjob.Attach(extra, pool, deliverySpec)
}

func deliverySpec(reservationID string, now time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey: "booking_confirmation:" + reservationID,
		SourceKind:  "booking_confirmation",
		SourceID:    reservationID,
		Template:    intent.ConfirmationV1(),
		SendBy:      now.Add(time.Hour),
	}
}
