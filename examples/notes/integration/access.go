//go:build integration

package main

import (
	"fmt"
	"os"

	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func main() {
	file, err := service.ParseConfigFlag("notes", "", os.Args[1:])
	if err != nil {
		reason, _ := configerr.Diagnostic(err)
		fmt.Fprintln(os.Stderr, "notes", reason)
		os.Exit(1)
	}
	notes.Main(file, 1, 7, allowed)
}

func allowed() bool {
	access, err := os.ReadFile("/run/notes/access")
	return err == nil && string(access) == "allow"
}
