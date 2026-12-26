package notes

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
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Main(file string, spaceID, actor int64, allowed func() bool) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	if err := run(file, spaceID, actor, allowed); err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "notes listen_failed")
		} else if reason, ok := configerr.Diagnostic(err); ok {
			fmt.Fprintln(os.Stderr, "notes", reason)
		} else {
			fmt.Fprintln(os.Stderr, "notes startup or shutdown failed")
		}
		os.Exit(1)
	}
}

func run(file string, spaceID, actor int64, allowed func() bool) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := service.Load[Config](file)
	if err != nil {
		return err
	}

	svcCtx, err := newServiceContext(ctx, c, spaceID, actor, allowed, func() bool { return ctx.Err() != nil })
	if err != nil {
		return err
	}
	server, err := svcCtx.server()
	if err != nil {
		return errors.Join(err, svcCtx.Close(ctx))
	}
	err = server.Serve(ctx)
	if errors.Is(err, web.ErrDrainTimeout) {
		return err
	}
	err = errors.Join(err, svcCtx.Close(ctx))
	slog.Info("notes shutdown", slog.String("phase", "logger_closing"))
	return err
}

func (s *ServiceContext) server() (*web.Server, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notes/get", s.get)
	mux.HandleFunc("POST /v1/notes/display", s.display)
	if s.Notes.source.pool != nil {
		mux.HandleFunc("POST /v1/notes/rename", s.rename)
	}
	return web.New(s.Config.Server(), mux, web.WithNoStore(), web.WithReady(s.Ready))
}
