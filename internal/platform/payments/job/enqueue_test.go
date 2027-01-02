package payenqueue_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	payenqueue "example.com/backend/internal/platform/payments/job"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service/configerr"
)

func TestSpecValidation(t *testing.T) {
	valid := payenqueue.Spec{
		TenantID:      "10000000-0000-4000-8000-000000000001",
		PrincipalID:   "10000000-0000-4000-8000-000000000002",
		ReservationID: "10000000-0000-4000-8000-0000000000ab",
		OrderID:       "10000000-0000-4000-8000-0000000000cd",
		AmountMinor:   1500,
		Currency:      "AZN",
		PaymentToken:  "tok_synth_ok",
		PayBy:         time.Now().UTC().Add(time.Hour),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid spec failed: %v", err)
	}
	withID := valid
	withID.PaymentID = "10000000-0000-7000-8000-000000000004"
	if err := withID.Validate(); err != nil {
		t.Fatalf("valid spec with explicit payment_id and order_id failed: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*payenqueue.Spec)
	}{
		{"bad_payment_id", func(s *payenqueue.Spec) { s.PaymentID = "not-a-uuid" }},
		{"nil_tenant", func(s *payenqueue.Spec) { s.TenantID = "00000000-0000-0000-0000-000000000000" }},
		{"bad_principal", func(s *payenqueue.Spec) { s.PrincipalID = "not-a-uuid" }},
		{"uppercase_reservation", func(s *payenqueue.Spec) { s.ReservationID = strings.ToUpper(s.ReservationID) }},
		{"missing_order_id", func(s *payenqueue.Spec) { s.OrderID = "" }},
		{"zero_amount", func(s *payenqueue.Spec) { s.AmountMinor = 0 }},
		{"lowercase_currency", func(s *payenqueue.Spec) { s.Currency = "usd" }},
		{"short_currency", func(s *payenqueue.Spec) { s.Currency = "US" }},
		{"missing_token", func(s *payenqueue.Spec) { s.PaymentToken = "" }},
		{"control_token", func(s *payenqueue.Spec) { s.PaymentToken = "tok\nbad" }},
		{"zero_pay_by", func(s *payenqueue.Spec) { s.PayBy = time.Time{} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.mutate(&s)
			if err := s.Validate(); !errors.Is(err, payenqueue.ErrInvalid) {
				t.Fatalf("got %v, want ErrInvalid", err)
			}
		})
	}
}

func TestProducerValidationAndGuards(t *testing.T) {
	if _, err := payenqueue.NewStripeProducer(""); !errors.Is(err, payenqueue.ErrInvalid) {
		t.Fatalf("NewStripeProducer(\"\") = %v, want ErrInvalid", err)
	}
	generic, err := payenqueue.NewProducer()
	if err != nil || !generic.Valid() {
		t.Fatalf("NewProducer() = (%v, %v)", generic, err)
	}
	stripe, err := payenqueue.NewStripeProducer("acct_test")
	if err != nil || !stripe.Valid() {
		t.Fatalf("NewStripeProducer() = (%v, %v)", stripe, err)
	}

	var nilProducer *payenqueue.Producer
	zeroProducer := &payenqueue.Producer{}
	if nilProducer.Valid() || zeroProducer.Valid() {
		t.Fatal("uninitialized producer reported Valid")
	}

	for _, tc := range []struct {
		name     string
		producer *payenqueue.Producer
		token    string
		want     bool
	}{
		{"nil_producer", nilProducer, "tok_synth_ok", false},
		{"zero_producer", zeroProducer, "tok_synth_ok", false},
		{"generic_valid", generic, "tok_synth_ok", true},
		{"generic_invalid", generic, "tok\nbad", false},
		{"stripe_test_token", stripe, payenqueue.StripeTestToken, true},
		{"stripe_other_token", stripe, "tok_synth_ok", false},
	} {
		if got := tc.producer.AcceptsToken(tc.token); got != tc.want {
			t.Errorf("%s AcceptsToken(%q) = %t, want %t", tc.name, tc.token, got, tc.want)
		}
	}

	pool := postgrestest.ClosedPool(t)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, p := range []*payenqueue.Producer{nilProducer, zeroProducer} {
		if err := p.CheckAccess(t.Context(), pool); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("uninitialized CheckAccess = %v, want ErrAssembly", err)
		}
		if _, err := p.StartTx(t.Context(), nil, payenqueue.Spec{}); !errors.Is(err, payenqueue.ErrInvalid) {
			t.Fatalf("uninitialized StartTx = %v, want ErrInvalid", err)
		}
	}
	for _, p := range []*payenqueue.Producer{generic, stripe} {
		if err := p.CheckAccess(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(nil pool) = %v, want postgres.ErrTarget", err)
		}
		if err := p.CheckAccess(canceled, pool); !errors.Is(err, context.Canceled) {
			t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled", err)
		}
		if _, err := p.StartTx(t.Context(), nil, payenqueue.Spec{}); !errors.Is(err, payenqueue.ErrInvalid) {
			t.Fatalf("StartTx(nil tx) = %v, want ErrInvalid", err)
		}
	}
	overCap := payenqueue.Spec{
		TenantID:      "10000000-0000-4000-8000-000000000001",
		PrincipalID:   "10000000-0000-4000-8000-000000000002",
		ReservationID: "10000000-0000-4000-8000-0000000000ab",
		OrderID:       "10000000-0000-4000-8000-0000000000cd",
		AmountMinor:   1_000_000_000_000,
		Currency:      "USD",
		PaymentToken:  payenqueue.StripeTestToken,
		PayBy:         time.Now().UTC().Add(time.Hour),
	}
	if _, err := stripe.StartTx(t.Context(), unusedTx{}, overCap); !errors.Is(err, payenqueue.ErrInvalid) {
		t.Fatalf("stripe.StartTx(over cap) = %v, want ErrInvalid before tx.Exec", err)
	}
}
