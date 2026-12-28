package receiver_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service/configerr"
	webhook "example.com/backend/internal/platform/stripepay/receiver"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

func TestWebhookBudgetBeforePostgres(t *testing.T) {
	c := webhook.Config{
		ListenOn: "127.0.0.1:8080", TimeoutMillis: 550, MaxBytes: 4096,
		MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		Stripe: stripe.Config{Source: stripe.Source{Scope: "payments"}},
	}
	if err := webhook.Run(t.Context(), "", c); !errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("no time for ingestion: %v", err)
	}
	c.TimeoutMillis++
	if err := c.Validate(); err != nil {
		t.Fatalf("positive ingestion window: %v", err)
	}
	if err := webhook.Run(t.Context(), "", c); !errors.Is(err, web.ErrConfig) {
		t.Fatalf("expected TLS preparation before network access: %v", err)
	}
}

func TestRunDefaultsScopeAndRequiresWebhookRole(t *testing.T) {
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}, &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile := filepath.Join(dir, "server.pem")
	keyFile := filepath.Join(dir, "server.key")
	secretFile := filepath.Join(dir, "secret")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretFile, []byte("whsec_test"), 0o600); err != nil {
		t.Fatal(err)
	}

	fix := postgrestest.WriteFixture(t, "pass\n")
	cfg := webhook.Config{
		ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096,
		MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		TLS:      web.TLS{CertFile: certFile, KeyFile: keyFile},
		Stripe:   stripe.Config{Source: stripe.Source{AccountID: "acct_rental"}, SecretFiles: []string{secretFile}},
		Postgres: fix.Config("paystripe", "paystripe_app"),
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("empty scope rejected: %v", err)
	}
	if err := webhook.Run(t.Context(), "", cfg); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("app login in receiver.Run returned %v, want postgres.ErrConfig", err)
	}
	cfg.Postgres = fix.Config("paystripe", "paystripe_webhook")
	cfg.Telemetry = &telemetry.Config{Enabled: true}
	if err := webhook.Run(t.Context(), "rental-stripe-webhook", cfg); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("webhook login did not reach telemetry validation: %v", err)
	}
}

func TestConfigValidationOrder(t *testing.T) {
	const canary = "private-config-canary"
	cfg := webhook.Config{
		ListenOn: canary, TimeoutMillis: 550, MaxBytes: 4096,
		MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		Stripe:    stripe.Config{Source: stripe.Source{Scope: canary, LiveMode: true}},
		Telemetry: &telemetry.Config{Enabled: true, Endpoint: canary},
	}
	cases := []struct {
		name, diagnostic string
		ingestConfig     bool
		correct          func()
	}{
		{
			name:       "HTTPS",
			diagnostic: "configuration_invalid component=server field=ListenOn reason=invalid",
			correct:    func() { cfg.ListenOn = "127.0.0.1:8080" },
		},
		{
			name:         "timeout",
			diagnostic:   "configuration_invalid component=stripe_webhook field=TimeoutMillis reason=conflict",
			ingestConfig: true,
			correct:      func() { cfg.TimeoutMillis = 551 },
		},
		{
			name:         "scope",
			diagnostic:   "configuration_invalid component=stripe_webhook field=Stripe.Source.Scope reason=invalid",
			ingestConfig: true,
			correct:      func() { cfg.Stripe.Source.Scope = "" },
		},
		{
			name:         "live_mode",
			diagnostic:   "configuration_invalid component=stripe_webhook field=Stripe.Source.LiveMode reason=unsupported",
			ingestConfig: true,
			correct:      func() { cfg.Stripe.Source.LiveMode = false },
		},
		{
			name:       "telemetry",
			diagnostic: "configuration_invalid component=telemetry field=Endpoint reason=invalid",
			correct:    func() { cfg.Telemetry = nil },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := cfg.Validate()
			if errors.Is(err, ingest.ErrConfig) != tc.ingestConfig {
				t.Errorf("ingest config error identity for %v, want %t", err, tc.ingestConfig)
			}
			if got, ok := configerr.Diagnostic(err); !ok || got != tc.diagnostic {
				t.Errorf("diagnostic = %q, want %q", got, tc.diagnostic)
			}
			if err == nil || !strings.Contains(err.Error(), tc.diagnostic) || strings.Contains(err.Error(), canary) {
				t.Errorf("unexpected config error %v", err)
			}
		})
		tc.correct()
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid configuration returned %v", err)
	}
}
