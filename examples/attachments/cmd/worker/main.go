package main

import (
	"time"

	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/internal/platform/filecleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func main() {
	jobs.Command[filecleanup.Config]{
		Owner:          "attachments",
		ConfigFile:     "examples/attachments/cmd/worker/worker.yaml",
		Postgres:       func(c *filecleanup.Config) postgres.Config { return c.Postgres },
		Telemetry:      func(c *filecleanup.Config) *telemetry.Config { return c.Telemetry },
		StartupTimeout: 5 * time.Second,
		Prepare:        cleanup.Prepare,
	}.Main()
}
