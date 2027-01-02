package outcome_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/tests/integration/payments/events/contract"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func TestEncodeRoundTrip(t *testing.T) {
	fact := payworker.Outcome{
		EventID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PaymentID: uuid.NewV7().String(),
		ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), DecidedAt: time.Now().UTC().Truncate(time.Microsecond),
		Status: payworker.StatusDeclined, DeclineCode: "expired", EvidenceSource: payworker.EvidencePreSendRejected,
	}
	msg, err := outcome.Encode(fact)
	if err != nil {
		t.Fatal(err)
	}
	id, pb, err := contract.Outcome.Decode(msg)
	if err != nil {
		t.Fatal(err)
	}
	if id.ID != fact.EventID || id.Entity != fact.ReservationID || id.Revision != 1 || !id.OccurredAt.Equal(fact.DecidedAt) ||
		pb.GetReservationId() != id.Entity || pb.GetPaymentId() != fact.PaymentID || pb.GetTenantId() != fact.TenantID || pb.GetOrderId() != fact.OrderID {
		t.Fatalf("publication changed identity: %+v %v", id, pb)
	}
	fact.Status = payworker.StatusProcessing
	if _, err := outcome.Encode(fact); !errors.Is(err, outcome.ErrInvalid) {
		t.Fatalf("nonterminal event: %v", err)
	}
}
