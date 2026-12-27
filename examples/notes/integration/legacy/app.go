//go:build integration

package legacy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func Main(file string, allowed func() bool) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	if err := run(file, allowed); err != nil {
		fmt.Fprintln(os.Stderr, "notes", service.LocalStartupReason(err, web.ErrListen))
		os.Exit(1)
	}
}

func run(file string, allowed func() bool) (err error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := service.Load[Config](file)
	if err != nil {
		return err
	}

	svcCtx, err := Open(ctx, c, allowed)
	if err != nil {
		return err
	}
	server, err := svcCtx.server()
	if err != nil {
		return errors.Join(err, svcCtx.Close(ctx))
	}
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			return
		}
		err = errors.Join(err, svcCtx.Close(ctx))
		slog.Info("notes shutdown", slog.String("phase", "logger_closing"))
	}()
	if err := server.Serve(ctx); err != nil {
		return err
	}
	return nil
}

func (s *ServiceContext) server() (*web.Server, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notes/get", s.get)
	mux.HandleFunc("POST /v1/notes/display", s.display)
	mux.HandleFunc("POST /v1/notes/rename", s.rename)
	return web.New(web.LocalServer(s.Config.LocalConfig), mux, web.WithNoStore(), web.WithReady(s.Ready))
}
