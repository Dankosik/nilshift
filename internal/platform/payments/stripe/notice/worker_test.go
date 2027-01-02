package stripenotice_test

import (
	"encoding/json/v2"
	"errors"
	"testing"

	"example.com/backend/internal/platform/payments/stripe/notice"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestAcceptedProjectionIdentity(t *testing.T) {
	source := stripe.Source{AccountID: "acct_shop", Scope: "payments"}
	n := stripe.Notice{Type: stripe.EventSucceeded, EventID: "evt_paid", Source: source, PaymentIntentID: "pi_purchase", Version: 1}
	projection, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	receipt := ingest.Receipt{EventID: n.EventID, Type: n.Type, Version: 1, SourceID: source.ID(), Projection: projection}
	got, err := stripenotice.Decode(source, receipt)
	if err != nil || got != n {
		t.Fatalf("valid projection: %v %v", got, err)
	}
	for _, change := range []func(*ingest.Receipt){
		func(r *ingest.Receipt) { r.EventID = "evt_other" },
		func(r *ingest.Receipt) { r.SourceID = "stripe:test:acct_other:payments" },
		func(r *ingest.Receipt) { r.Type = stripe.EventProcessing },
		func(r *ingest.Receipt) { r.Version++ },
	} {
		r := receipt
		change(&r)
		if _, err := stripenotice.Decode(source, r); !errors.Is(err, payworker.ErrRejected) {
			t.Errorf("accepted mismatched receipt: %v", err)
		}
	}
	n.PaymentIntentID = "pi_purchase_secret_value"
	receipt.Projection, err = json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stripenotice.Decode(source, receipt); !errors.Is(err, payworker.ErrRejected) {
		t.Errorf("accepted a client secret as a payment intent ID: %v", err)
	}
}
