package main

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/tests/integration/tickets/worker"
)

func main() {
	cmd := jobs.StandardCommand("tickets", "tests/integration/tickets/cmd/worker/worker.yaml", worker.Assemble)
	cmd.CheckAccess = worker.CheckAccess
	cmd.Main()
}
