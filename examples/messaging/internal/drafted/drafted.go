package drafted

import (
	"time"

	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/strict"
)

const (
	Destination = "ORDERS"
	Subject     = "orders.drafted.v1"
)

var Contract = event.Proto(Subject, func(o event.Occurrence, payload *v1.OrderDrafted) bool {
	return o.Revision == 1 && o.CausationID == "" && ValidateSnapshot(o.Entity, payload) == nil
})

func Encode(id string, at time.Time, payload *v1.OrderDrafted) (event.Message, error) {
	return Contract.Encode(id, event.Occurrence{Entity: payload.GetDraftId(), Revision: 1, OccurredAt: at}, payload)
}

func ValidateSnapshot(entity string, p *v1.OrderDrafted) error {
	if entity != p.GetDraftId() {
		return event.ErrInvalid
	}
	return Validate(p)
}

func Validate(p *v1.OrderDrafted) error {
	if p == nil || !strict.ValidUUID(p.GetDraftId()) || !strict.ValidUUID(p.GetProductId()) || p.GetQuantity() <= 0 ||
		p.AmountMinor == nil || p.GetAmountMinor() < 0 || p.GetCurrency() != "USD" || p.GetOfferRevision() <= 0 {
		return event.ErrInvalid
	}
	return nil
}
