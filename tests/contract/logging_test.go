package contract_test

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"strings"
	"testing"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/service"
)

func TestCredentialValuesInStructuredLogs(t *testing.T) {
	const canary = "private-value-74283"
	var buf bytes.Buffer
	logger := service.NewLogger(&buf).With(slog.Any("config", browser.Config{ClientSecret: canary}))
	logger.InfoContext(t.Context(), "processing",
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
	if record.Config != "[redacted]" || record.Login != "[redacted]" ||
		record.Payment.Spec != "[redacted]" || record.Payment.Charge != "[redacted]" ||
		record.Payment.Outcome != "accepted" {
		t.Fatalf("unexpected credential event: %+v", record)
	}
}
