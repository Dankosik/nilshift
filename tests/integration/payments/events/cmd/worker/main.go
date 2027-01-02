package main

import (
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/tests/integration/payments/events/outcome"
	"example.com/backend/tests/integration/payments/internal/demo"
)

func main() {
	payworker.WorkerCommand("tests/integration/payments/events/cmd/worker/worker.yaml", demo.Open, outcome.Settlement()).Main()
}
