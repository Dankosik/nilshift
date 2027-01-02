package receiver_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/stripe/receiver"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestPaymentEndpoint(t *testing.T) {
	file := filepath.Join(t.TempDir(), "endpoint")
	if err := os.WriteFile(file, []byte("whsec_test"), 0o600); err != nil {
		t.Fatal(err)
	}
	want := stripe.Source{AccountID: "acct_rental", Scope: paymentstate.StripeWebhookScope}
	for _, scope := range []string{"", paymentstate.StripeWebhookScope} {
		cfg := stripe.Config{Source: stripe.Source{AccountID: "acct_rental", Scope: scope}, SecretFiles: []string{file}}
		v, err := receiver.Prepare(cfg)
		if err != nil || v.Source() != want {
			t.Fatalf("scope %q: wrong verifier: %v %v", scope, v, err)
		}
	}
	for _, bad := range []stripe.Source{{AccountID: "acct_rental", Scope: "payments", LiveMode: true}, {AccountID: "acct_rental", Scope: "orders"}} {
		cfg := stripe.Config{Source: bad, SecretFiles: []string{file}}
		if v, err := receiver.Prepare(cfg); v != nil || !errors.Is(err, ingest.ErrConfig) {
			t.Errorf("admitted %v: %v", bad, err)
		}
	}

	pool := postgrestest.ClosedPool(t)
	valid, err := receiver.Prepare(stripe.Config{Source: stripe.Source{AccountID: "acct_rental"}, SecretFiles: []string{file}})
	if err != nil {
		t.Fatal(err)
	}
	if h, err := receiver.Endpoint(t.Context(), pool, nil, 4096, time.Second); h != nil || !errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("nil verifier returned h=%v err=%v, want ingest.ErrConfig", h, err)
	}
	if h, err := receiver.Endpoint(t.Context(), nil, valid, 4096, time.Second); h != nil || !errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("nil pool returned h=%v err=%v, want ingest.ErrConfig", h, err)
	}
	if h, err := receiver.Endpoint(t.Context(), pool, valid, 4096, 2*time.Second); h != nil || !errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("excessive commit reserve returned h=%v err=%v, want ingest.ErrConfig", h, err)
	}
	for _, bad := range []stripe.Source{
		{AccountID: "acct_rental", Scope: "payments", LiveMode: true},
		{AccountID: "acct_rental", Scope: "orders"},
	} {
		v, err := stripe.New(stripe.Config{Source: bad, SecretFiles: []string{file}})
		if err != nil {
			t.Fatal(err)
		}
		if h, err := receiver.Endpoint(t.Context(), pool, v, 4096, time.Second); h != nil || !errors.Is(err, ingest.ErrConfig) {
			t.Fatalf("Endpoint accepted invalid verifier source %v: h=%v err=%v", bad, h, err)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if h, err := receiver.Endpoint(canceled, pool, valid, 4096, time.Second); h != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Endpoint returned h=%v err=%v, want context.Canceled", h, err)
	}
}
