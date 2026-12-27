package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/internal/platform/service"
)

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	path, err := service.ParseConfigFlag("paystripe-api", "", args)
	if err != nil {
		fmt.Fprintln(os.Stderr, app.Failure(err))
		return 1
	}
	cfg, err := service.Load[app.StripeConfig](path)
	if err != nil {
		fmt.Fprintln(os.Stderr, app.Failure(err))
		return 1
	}
	if err := app.RunStripe(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, app.Failure(err))
		return 1
	}
	return 0
}
