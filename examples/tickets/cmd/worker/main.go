package main

import (
	"example.com/backend/examples/tickets/worker"
	"example.com/backend/internal/platform/jobs"
)

func main() {
	cmd := jobs.StandardCommand("tickets", "examples/tickets/cmd/worker/worker.yaml", worker.Assemble)
	cmd.CheckAccess = worker.CheckAccess
	cmd.Main()
}
