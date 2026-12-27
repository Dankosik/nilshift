package main

import (
	"example.com/backend/examples/tickets/worker"
	"example.com/backend/internal/platform/jobs"
)

func main() {
	jobs.Command[jobs.Config]{
		Owner: "tickets", ConfigFile: "examples/tickets/cmd/worker/worker.yaml",
		CheckAccess: worker.CheckAccess, Assemble: worker.Assemble,
	}.Main()
}
