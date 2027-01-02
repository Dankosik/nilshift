package main

import (
	"example.com/backend/internal/platform/payments/relay"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func main() {
	paymentrelay.Runner(outcome.Publication()).Command("tests/integration/payments/events/cmd/relay/relay.yaml").Main()
}
