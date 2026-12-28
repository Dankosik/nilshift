package main

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/internal/demo"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func main() {
	payworker.WorkerCommand("examples/payments/events/cmd/worker/worker.yaml", demo.Open, outcome.Settlement()).Main()
}
