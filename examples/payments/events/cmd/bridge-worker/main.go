package main

import (
	"example.com/backend/examples/payments/events/jobregistry"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func main() {
	payworker.WorkerCommand("examples/payments/events/cmd/worker/worker.yaml", jobregistry.PaymentBridgeWorker).Main()
}
