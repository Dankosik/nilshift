package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/payments/stripe/webhook"
	"example.com/backend/internal/platform/service"
)

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	path, err := service.ParseConfigFlag("payments-stripe-webhook", "", args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "configuration_invalid")
		return 1
	}
	cfg, err := service.Load[webhook.Config](path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "configuration_invalid")
		return 1
	}
	if err := webhook.Run(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "webhook_server_failed")
		return 1
	}
	return 0
}
