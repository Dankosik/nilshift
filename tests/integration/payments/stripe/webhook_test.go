package stripe_test

import (
	"testing"

	"example.com/backend/internal/platform/payments/stripe/receiver"
	"example.com/backend/tests/integration/payments/stripe/internal/api"
)

func TestWebhookContract(t *testing.T) {
	if receiver.Path != api.ReceiveStripePath {
		t.Fatal("Stripe endpoint differs from the published API")
	}
}
