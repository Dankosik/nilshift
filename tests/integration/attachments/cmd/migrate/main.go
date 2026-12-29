package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/tests/integration/attachments"
)

func main() {
	if len(os.Args) == 3 && os.Args[1] == "--copy-objects" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		err := copyObjects(ctx, os.Args[2])
		cancel()
		if err != nil {
			fmt.Fprintln(os.Stderr, "attachment_copy_failed", err)
			os.Exit(1)
		}
		return
	}
	attachments.Migrations().Main()
}
