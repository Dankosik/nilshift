package main

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/paymentrelay"
)

func main() {
	paymentrelay.Runner(outcome.Publication()).Command("examples/payments/events/cmd/relay/relay.yaml").Main()
}
