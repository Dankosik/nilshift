package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type config struct {
	service.LocalConfig `yaml:",inline"`
	Cache               *redis.Config     `yaml:"Cache"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
}

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "notes display", service.LocalStartupReason(err, web.ErrListen))
		os.Exit(1)
	}
}

func run() (err error) {
	file, err := service.ParseConfigFlag("display", "examples/notes/cmd/display/display.yaml", os.Args[1:])
	if err != nil {
		return err
	}
	cfg, err := service.Load[config](file)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var tel *telemetry.Handle
	if cfg.Telemetry != nil && cfg.Telemetry.Enabled {
		tel, err = telemetry.Start(ctx, "notes", *cfg.Telemetry)
		if err != nil {
			return err
		}
	}
	var view *display.Preview
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), web.CleanupTimeout)
		defer cancel()
		err = errors.Join(err, view.Close(cleanup, tel))
	}()
	var cache *goredis.Client
	if cfg.Cache != nil {
		cache, err = redis.NewClient(*cfg.Cache)
		if err != nil {
			return err
		}
	}
	mux := http.NewServeMux()
	view = display.Mount(mux, cfg.MaxBytes, cache, func() bool { return ctx.Err() != nil })
	server, err := web.New(cfg.Server(), mux, web.WithNoStore())
	if err != nil {
		return err
	}
	return server.Serve(ctx)
}
