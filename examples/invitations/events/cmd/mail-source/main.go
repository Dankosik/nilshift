package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

const defaultConfigFile = "examples/invitations/events/cmd/mail-source/source.yaml"

var (
	errPostgres = errors.New("postgres_startup_failed")
	errStartup  = errors.New("rpc_startup_failed")
)

func parseConfigFlag(args []string) (string, error) {
	return service.ParseConfigFlag("mail-source", defaultConfigFile, args)
}

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	file, err := parseConfigFlag(os.Args[1:])
	if err == nil {
		err = run(file)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "invitations mail source failed", failureCause(err))
		os.Exit(1)
	}
}

func failureCause(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	switch {
	case errors.Is(err, errPostgres):
		return errPostgres.Error()
	case errors.Is(err, errStartup):
		return errStartup.Error()
	case errors.Is(err, peer.ErrListen):
		return peer.ErrListen.Error()
	case errors.Is(err, peer.ErrDrainTimeout):
		return peer.ErrDrainTimeout.Error()
	case errors.Is(err, peer.ErrServe):
		return peer.ErrServe.Error()
	default:
		return "unexpected_error"
	}
}

func run(file string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runWithContext(ctx, file)
}

func runWithContext(ctx context.Context, file string) error {
	c, err := service.Load[mailserver.Config](file)
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPrimaryReadPool(startup, "invitations", c.Postgres)
	if err != nil {
		if ctxErr := startup.Err(); ctxErr != nil {
			return errors.Join(errPostgres, ctxErr)
		}
		return errors.Join(errPostgres, err)
	}
	defer func() {
		if !errors.Is(err, peer.ErrDrainTimeout) {
			pool.Close()
		}
	}()
	server, err := mailserver.NewServer(startup, c.RPC, svc.Invitations{DB: pool})
	if err != nil {
		if ctxErr := startup.Err(); ctxErr != nil {
			return errors.Join(errStartup, ctxErr)
		}
		return errors.Join(errStartup, err)
	}
	defer server.Stop()
	if err := startup.Err(); err != nil {
		return errors.Join(errStartup, err)
	}
	cancel()
	err = server.Serve(ctx)
	return err
}
