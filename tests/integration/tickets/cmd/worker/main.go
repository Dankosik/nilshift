package main

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/tests/integration/tickets/worker"
)

func main() {
	jobs.Command[jobs.Config]{
		Owner:       "tickets",
		ConfigFile:  "tests/integration/tickets/cmd/worker/worker.yaml",
		CheckAccess: worker.CheckAccess,
		Assemble:    worker.Assemble,
	}.Main()
}
