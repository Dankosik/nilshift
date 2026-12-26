package main

import (
	"example.com/backend/examples/invitations/jobs/webhooks/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func main() {
	jobs.Command[worker.Config]{
		Owner:     "invitations",
		Postgres:  func(c *worker.Config) postgres.Config { return c.Postgres },
		Telemetry: func(c *worker.Config) *telemetry.Config { return c.Telemetry },
		Run:       worker.Run,
	}.Main()
}
