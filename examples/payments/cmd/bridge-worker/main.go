package main

import payworker "example.com/backend/internal/platform/paymentworker"

func main() {
	payworker.WorkerCommand("examples/payments/cmd/worker/worker.yaml", payworker.LocalBridgeWorker).Main()
}
