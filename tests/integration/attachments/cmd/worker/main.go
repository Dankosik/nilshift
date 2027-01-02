package main

import (
	"time"

	"example.com/backend/internal/platform/files/filecleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/tests/integration/attachments/internal/cleanup"
)

func main() {
	jobs.Command[filecleanup.Config]{
		Owner:          "attachments",
		ConfigFile:     "tests/integration/attachments/cmd/worker/worker.yaml",
		StartupTimeout: 5 * time.Second,
		Prepare:        cleanup.Prepare,
	}.Main()
}
