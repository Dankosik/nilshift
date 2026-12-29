//go:build integration

package main

import (
	"os"

	"github.com/redis/go-redis/v9/logging"

	"example.com/backend/tests/integration/notes/integration/legacy"
)

func main() {
	logging.Disable()
	legacy.Main(allowed)
}

func allowed() bool {
	access, err := os.ReadFile("/run/notes/access")
	return err == nil && string(access) == "allow"
}
