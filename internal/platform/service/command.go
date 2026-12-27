package service

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func RunConfigured[C any](name, defaultFile string, run func(context.Context, C) error, report func(error)) {
	slog.SetDefault(NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	path, err := ParseConfigFlag(name, defaultFile, os.Args[1:])
	if err == nil {
		var cfg C
		cfg, err = Load[C](path)
		if err == nil {
			err = run(ctx, cfg)
		}
	}
	stop()
	if err != nil {
		report(err)
		os.Exit(1)
	}
}
