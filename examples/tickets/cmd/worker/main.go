package main

import (
	"example.com/backend/examples/tickets/worker"
	"example.com/backend/internal/platform/jobs"
)

func main() {
	jobs.Main("tickets", "examples/tickets/cmd/worker/worker.yaml", worker.Run)
}
