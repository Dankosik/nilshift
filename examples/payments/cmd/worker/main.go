package main

import (
	"example.com/backend/examples/payments/internal/demo"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func main() {
	payworker.WorkerCommand("examples/payments/cmd/worker/worker.yaml", demo.Open, payworker.LocalSettlement()).Main()
}
