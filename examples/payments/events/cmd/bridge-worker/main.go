package main

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/internal/demo"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func main() {
	payworker.WorkerCommand("examples/payments/events/cmd/worker/worker.yaml", demo.Open, jobregistry.PaymentBridgeWorker).Main()
}
