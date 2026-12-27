package main

import (
	"example.com/backend/examples/tickets/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func main() {
	jobs.Command[jobs.Config]{
		Owner: "tickets", ConfigFile: "examples/tickets/cmd/worker/worker.yaml",
		Postgres:    func(c *jobs.Config) postgres.Config { return c.Postgres },
		Telemetry:   func(c *jobs.Config) *telemetry.Config { return c.Telemetry },
		CheckAccess: worker.CheckAccess, Assemble: worker.Assemble,
	}.Main()
}
