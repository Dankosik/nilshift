package main

import (
	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

func main() {
	jobs.Command[cleanup.Config]{
		Owner:      "attachments",
		ConfigFile: "examples/attachments/cmd/worker/worker.yaml",
		Postgres:   func(c *cleanup.Config) postgres.Config { return c.Postgres },
		Telemetry:  jobs.NoTelemetry[cleanup.Config],
		Run:        cleanup.Serve,
	}.Main()
}
