package contract

import (
	v1 "example.com/backend/examples/payments/events/gen/events/payments/v1"
	"example.com/backend/internal/platform/event"
)

const Stream = "PAYMENTS"

var Outcome = event.Proto("payments.outcome.v1", func(o event.Occurrence, p *v1.PaymentOutcome) bool {
	return o.Revision == 1 && o.CausationID == "" && o.Entity == p.GetReservationId()
})
