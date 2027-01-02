package contract

import (
	"example.com/backend/internal/platform/messaging/event"
	v1 "example.com/backend/tests/integration/payments/events/gen/events/payments/v1"
)

const Stream = "PAYMENTS"

var Outcome = event.Proto("payments.outcome.v1", func(o event.Occurrence, p *v1.PaymentOutcome) bool {
	return o.Revision == 1 && o.CausationID == "" && o.Entity == p.GetReservationId()
})
