package webhook_test

import (
	"errors"
	"strings"
	"testing"

	"example.com/backend/examples/payments/stripe/webhook"
	"example.com/backend/internal/platform/service/configerr"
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
	if err := webhook.Run(t.Context(), c); !errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("no time for ingestion: %v", err)
	}
	c.TimeoutMillis++
	if err := c.Validate(); err != nil {
		t.Fatalf("positive ingestion window: %v", err)
	}
	if err := webhook.Run(t.Context(), c); !errors.Is(err, web.ErrConfig) {
		t.Fatalf("expected TLS preparation before network access: %v", err)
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
			correct:      func() { cfg.Stripe.Source.Scope = "payments" },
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
