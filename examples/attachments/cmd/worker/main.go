package main

import (
	"time"

	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/internal/platform/filecleanup"
	"example.com/backend/internal/platform/jobs"
)

func main() {
	jobs.Command[filecleanup.Config]{
		Owner:          "attachments",
		ConfigFile:     "examples/attachments/cmd/worker/worker.yaml",
		StartupTimeout: 5 * time.Second,
		Prepare:        cleanup.Prepare,
	}.Main()
}
