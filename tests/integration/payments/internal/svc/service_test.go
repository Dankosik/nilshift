package svc_test

import (
	"log/slog"
	"testing"

	"example.com/backend/tests/integration/payments/internal/svc"
)

func TestStartRequestOmitsPaymentTokenFromLogs(t *testing.T) {
	req := svc.StartRequest{PaymentToken: "tok_private"}
	if got := slog.AnyValue(req).Resolve(); !got.Equal(slog.StringValue("[redacted]")) {
		t.Fatal("payment request exposed its token to slog")
	}
}
