package subscriber_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/tests/integration/inventory/events/subscriber"
	v1 "example.com/backend/tests/integration/payments/events/gen/events/payments/v1"
)

func TestOutcomeBinding(t *testing.T) {
	pb := &v1.PaymentOutcome{
		TenantId: uuid.NewV7().String(), PaymentId: uuid.NewV7().String(),
		ReservationId: uuid.NewV7().String(), OrderId: uuid.NewV7().String(),
		Status:         v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED,
		EvidenceSource: "provider_direct", ProviderName: "gateway", ProviderChargeId: "charge",
	}
	msg, err := subscriber.PaymentOutcome.EncodeProto(uuid.NewV7().String(), pb.GetReservationId(), 1, time.Now(), pb)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := subscriber.Decode(msg); err != nil {
		t.Fatal(err)
	}
	if handler, err := subscriber.NewConsumerApply("another"); handler.Valid() || !errors.Is(err, inbox.ErrConfig) {
		t.Fatalf("wrong consumer: %v", err)
	}
	for _, tc := range []struct {
		entity   string
		revision int64
	}{
		{uuid.NewV7().String(), 1},
		{pb.GetReservationId(), 2},
	} {
		msg, err := subscriber.PaymentOutcome.EncodeProto(uuid.NewV7().String(), tc.entity, tc.revision, time.Now(), pb)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := subscriber.Decode(msg); !errors.Is(err, inbox.ErrInvalid) {
			t.Fatalf("mismatched entity or revision accepted: %v", err)
		}
	}
}
