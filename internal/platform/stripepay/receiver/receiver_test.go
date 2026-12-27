package receiver_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/stripepay/receiver"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestPaymentEndpoint(t *testing.T) {
	file := filepath.Join(t.TempDir(), "endpoint")
	if err := os.WriteFile(file, []byte("whsec_test"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := stripe.Config{Source: stripe.Source{AccountID: "acct_rental", Scope: "payments"}, SecretFiles: []string{file}}
	v, err := receiver.Prepare(cfg)
	if err != nil || v.Source() != cfg.Source {
		t.Fatalf("wrong verifier: %v %v", v, err)
	}
	for _, bad := range []stripe.Source{{AccountID: "acct_rental", Scope: "payments", LiveMode: true}, {AccountID: "acct_rental", Scope: "orders"}} {
		cfg.Source = bad
		if v, err := receiver.Prepare(cfg); v != nil || !errors.Is(err, ingest.ErrConfig) {
			t.Errorf("admitted %v: %v", bad, err)
		}
	}
}
