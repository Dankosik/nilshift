package stripenotice_test

import (
	"encoding/json/v2"
	"errors"
	"testing"

	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripenotice"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestAcceptedProjectionIdentity(t *testing.T) {
	t.Parallel()
	source := stripe.Source{AccountID: "acct_shop", Scope: "payments"}
	base := stripe.Notice{
		Type:            stripe.EventSucceeded,
		EventID:         "evt_paid",
		Source:          source,
		PaymentIntentID: "pi_purchase",
		Version:         stripe.ProjectionVersion,
	}
	marshal := func(t *testing.T, n stripe.Notice) []byte {
		t.Helper()
		raw, err := json.Marshal(n)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	receiptFor := func(t *testing.T, n stripe.Notice) ingest.Receipt {
		t.Helper()
		return ingest.Receipt{
			EventID:    n.EventID,
			Type:       n.Type,
			Version:    n.Version,
			SourceID:   n.Source.ID(),
			Projection: marshal(t, n),
		}
	}

	for _, eventType := range []string{stripe.EventSucceeded, stripe.EventProcessing} {
		t.Run("valid/"+eventType, func(t *testing.T) {
			t.Parallel()
			want := base
			want.Type = eventType
			got, err := stripenotice.Decode(source, receiptFor(t, want))
			if err != nil || got != want {
				t.Fatalf("Decode() = %+v, %v, want %+v, nil", got, err, want)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		mutate func(*ingest.Receipt, *stripe.Notice)
		raw    []byte
	}{
		{
			name:   "mismatched_receipt_event_id",
			mutate: func(r *ingest.Receipt, _ *stripe.Notice) { r.EventID = "evt_other" },
		},
		{
			name:   "mismatched_receipt_source_id",
			mutate: func(r *ingest.Receipt, _ *stripe.Notice) { r.SourceID = "stripe:test:acct_other:payments" },
		},
		{
			name:   "mismatched_receipt_type",
			mutate: func(r *ingest.Receipt, _ *stripe.Notice) { r.Type = stripe.EventProcessing },
		},
		{
			name:   "mismatched_receipt_version",
			mutate: func(r *ingest.Receipt, _ *stripe.Notice) { r.Version++ },
		},
		{
			name: "malformed_projection_json",
			raw:  []byte("{"),
		},
		{
			name:   "mismatched_projection_version",
			mutate: func(_ *ingest.Receipt, n *stripe.Notice) { n.Version = stripe.ProjectionVersion + 1 },
		},
		{
			name: "unsupported_projection_version",
			mutate: func(r *ingest.Receipt, n *stripe.Notice) {
				r.Version = stripe.ProjectionVersion + 1
				n.Version = r.Version
			},
		},
		{
			name:   "mismatched_projection_source",
			mutate: func(_ *ingest.Receipt, n *stripe.Notice) { n.Source.AccountID = "acct_other" },
		},
		{
			name: "empty_event_id",
			mutate: func(r *ingest.Receipt, n *stripe.Notice) {
				r.EventID = ""
				n.EventID = ""
			},
		},
		{
			name: "whitespace_event_id",
			mutate: func(r *ingest.Receipt, n *stripe.Notice) {
				r.EventID = "evt paid"
				n.EventID = "evt paid"
			},
		},
		{
			name: "unsupported_event_type",
			mutate: func(r *ingest.Receipt, n *stripe.Notice) {
				r.Type = "v1.payment_intent.created"
				n.Type = r.Type
			},
		},
		{
			name:   "client_secret_as_intent_id",
			mutate: func(_ *ingest.Receipt, n *stripe.Notice) { n.PaymentIntentID = "pi_purchase_secret_value" },
		},
		{
			name:   "invalid_intent_id_prefix",
			mutate: func(_ *ingest.Receipt, n *stripe.Notice) { n.PaymentIntentID = "ch_purchase" },
		},
	} {
		t.Run("rejected/"+tc.name, func(t *testing.T) {
			t.Parallel()
			notice := base
			receipt := receiptFor(t, notice)
			if tc.mutate != nil {
				tc.mutate(&receipt, &notice)
				receipt.Projection = marshal(t, notice)
			}
			if tc.raw != nil {
				receipt.Projection = tc.raw
			}
			if _, err := stripenotice.Decode(source, receipt); !errors.Is(err, payworker.ErrRejected) {
				t.Fatalf("Decode() err = %v, want payworker.ErrRejected", err)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		source stripe.Source
		event  string
	}{
		{"zero_source", stripe.Source{}, ""},
		{"live_mode_source", stripe.Source{AccountID: "acct_shop", Scope: "payments", LiveMode: true}, "evt_paid"},
		{"wrong_scope", stripe.Source{AccountID: "acct_shop", Scope: "billing"}, "evt_paid"},
		{"invalid_account_id", stripe.Source{AccountID: "shop", Scope: "payments"}, "evt_paid"},
	} {
		t.Run("rejected_source/"+tc.name, func(t *testing.T) {
			t.Parallel()
			n := base
			n.Source = tc.source
			n.EventID = tc.event
			if _, err := stripenotice.Decode(tc.source, receiptFor(t, n)); !errors.Is(err, payworker.ErrRejected) {
				t.Fatalf("Decode(%+v) err = %v, want payworker.ErrRejected", tc.source, err)
			}
		})
	}
}
