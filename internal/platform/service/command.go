package service

import (
	"context"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func Main(exec func(context.Context, []string, io.Writer) int) {
	slog.SetDefault(NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	code := exec(ctx, args, os.Stderr)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func RunConfigured[C any](name, defaultFile string, run func(context.Context, C) error, report func(error)) {
	Main(func(ctx context.Context, args []string, _ io.Writer) int {
		cfg, err := LoadConfig[C](ctx, name, defaultFile, args)
		if err == nil {
			err = run(ctx, cfg)
		}
		if err != nil {
			report(err)
			return 1
		}
		return 0
	})
}

func LoadConfig[C any](ctx context.Context, name, defaultFile string, args []string) (C, error) {
	var zero C
	path, err := ParseConfigFlag(name, defaultFile, args)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	cfg, err := Load[C](path)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return cfg, nil
}
