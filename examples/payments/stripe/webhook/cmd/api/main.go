package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/payments/internal/startup"
	"example.com/backend/examples/payments/stripe/webhook"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	path, err := service.ParseConfigFlag("payments-stripe-webhook", "", args)
	if err == nil {
		var cfg webhook.Config
		cfg, err = service.Load[webhook.Config](path)
		if err == nil {
			err = webhook.Run(ctx, cfg)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, failureReason(err))
		return 1
	}
	return 0
}

func failureReason(err error) string {
	if reason, ok := configerr.Diagnostic(err); ok {
		return reason
	}
	if reason, ok := startup.Reason(err); ok {
		return reason
	}
	return "webhook_server_failed"
}
