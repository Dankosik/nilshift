package contract_test

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/telemetry/correlation"
)

func TestCredentialValuesInStructuredLogs(t *testing.T) {
	t.Parallel()
	const canary = "private-value-74283"
	var buf bytes.Buffer
	logger := correlation.NewLogger(&buf).With(slog.Any("config", browser.Config{ClientSecret: canary}))
	logger.InfoContext(t.Context(), "processing",
		slog.Any("mailer", resend.Config{ReplyTo: canary}),
		slog.Any("login", identity.IDBinding{Nonce: canary, AccessToken: canary}),
		slog.Group("payment",
			slog.Any("spec", payenqueue.Spec{PaymentToken: canary}),
			slog.Any("charge", payworker.ChargeRequest{PaymentToken: canary}),
			slog.String("outcome", "accepted"),
		),
	)
	if strings.Contains(buf.String(), canary) {
		t.Fatal("credential reached the JSON output")
	}
	var record struct {
		Config  string `json:"config"`
		Mailer  string `json:"mailer"`
		Login   string `json:"login"`
		Payment struct {
			Spec    string `json:"spec"`
			Charge  string `json:"charge"`
			Outcome string `json:"outcome"`
		} `json:"payment"`
	}
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record.Config != "[redacted]" || record.Mailer != "[redacted]" || record.Login != "[redacted]" ||
		record.Payment.Spec != "[redacted]" || record.Payment.Charge != "[redacted]" ||
		record.Payment.Outcome != "accepted" {
		t.Fatalf("unexpected credential event: %+v", record)
	}
}

func TestCredentialFormatting(t *testing.T) {
	t.Parallel()
	const canary = "private-token-74283"
	login := identity.IDBinding{Nonce: canary, AccessToken: canary}
	payment := payenqueue.Spec{PaymentToken: canary}
	charge := payworker.ChargeRequest{PaymentToken: canary}
	for _, v := range []any{login, &login, payment, &payment, charge, &charge} {
		for _, format := range []string{"%v", "%+v", "%#v"} {
			got := fmt.Sprintf(format, v)
			if strings.Contains(got, canary) || !strings.Contains(got, "[redacted]") {
				t.Errorf("%T with %s did not redact credentials", v, format)
			}
		}
	}
}
