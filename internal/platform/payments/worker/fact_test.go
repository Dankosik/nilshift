package payworker_test

import (
	"strings"
	"testing"
	"time"
	"uuid"

	payworker "example.com/backend/internal/platform/payments/worker"
)

func TestOutcomeRequiresIdentityAndDecisionTime(t *testing.T) {
	o := payworker.Outcome{
		EventID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PaymentID: uuid.NewV7().String(),
		ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), DecidedAt: time.Unix(1_800_000_000, 0),
		Status: payworker.StatusSucceeded, EvidenceSource: payworker.EvidenceProviderDirect,
		ProviderName: "shop", ProviderChargeID: "ch_7",
	}
	if !o.Valid() || (payworker.Outcome{}).Valid() {
		t.Fatal("expected only the complete outcome to be valid")
	}
	for name, id := range map[string]*string{
		"event": &o.EventID, "tenant": &o.TenantID, "payment": &o.PaymentID,
		"reservation": &o.ReservationID, "order": &o.OrderID,
	} {
		original := *id
		for _, invalid := range []string{"", uuid.Nil().String(), "A0000000-0000-4000-8000-000000000001"} {
			*id = invalid
			if o.Valid() {
				t.Errorf("accepted invalid %s ID %q", name, invalid)
			}
		}
		*id = original
	}
	o.DecidedAt = time.Time{}
	if o.Valid() {
		t.Fatal("accepted a decision without a timestamp")
	}
}

func TestOutcomeRequiresConsistentEvidence(t *testing.T) {
	code := strings.Repeat("ø", 32)
	for _, tc := range []struct {
		status                         payworker.ChargeStatus
		source, provider, charge, code string
		want                           bool
	}{
		{payworker.StatusSucceeded, "operator_verified", "shop", "ch_7", "", true},
		{payworker.StatusSucceeded, "operator_asserted", "shop", "ch_7", "", false},
		{payworker.StatusSucceeded, "operator_asserted", "", "", "", false},
		{payworker.StatusSucceeded, "provider_direct", "shop", "ch_7", "declined", false},
		{payworker.StatusSucceeded, "provider_inquiry", "shop", "", "", false},
		{payworker.StatusProcessing, "provider_inquiry", "shop", "ch_7", "", false},
		{payworker.StatusDeclined, "provider_inquiry", "shop", "ch_7", code, true},
		{payworker.StatusDeclined, "provider_direct", "bad name", "ch_7", code, false},
		{payworker.StatusDeclined, "provider_direct", "shop", "ch_7", "", false},
		{payworker.StatusDeclined, "pre_send_rejected", "", "", "expired", true},
		{payworker.StatusDeclined, "pre_send_rejected", "", "ch_7", "expired", false},
		{payworker.StatusDeclined, "operator_asserted", "", "", "void", true},
		{payworker.StatusDeclined, "operator_asserted", "shop", "", "void", false},
		{payworker.StatusDeclined, "operator_asserted", "", "", code + "a", false},
		{payworker.StatusDeclined, "operator_asserted", "", "", " void", false},
		{payworker.StatusDeclined, "unknown", "shop", "ch_7", code, false},
	} {
		o := payworker.Outcome{
			EventID: uuid.NewV7().String(), TenantID: uuid.NewV7().String(), PaymentID: uuid.NewV7().String(),
			ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), DecidedAt: time.Unix(1_800_000_000, 0),
			Status: tc.status, EvidenceSource: tc.source, ProviderName: tc.provider, ProviderChargeID: tc.charge, DeclineCode: tc.code,
		}
		if got := o.Valid(); got != tc.want {
			t.Errorf("Valid() = %t for %+v", got, tc)
		}
	}
}
