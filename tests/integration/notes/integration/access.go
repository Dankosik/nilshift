//go:build integration

package main

import (
	"fmt"
	"os"

	"github.com/redis/go-redis/v9/logging"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/tests/integration/notes/integration/legacy"
)

func main() {
	logging.Disable()
	file, err := service.ParseConfigFlag("notes", "", os.Args[1:])
	if err != nil {
		reason, _ := configerr.Diagnostic(err)
		fmt.Fprintln(os.Stderr, "notes", reason)
		os.Exit(1)
	}
	legacy.Main(file, allowed)
}

func allowed() bool {
	access, err := os.ReadFile("/run/notes/access")
	return err == nil && string(access) == "allow"
}
