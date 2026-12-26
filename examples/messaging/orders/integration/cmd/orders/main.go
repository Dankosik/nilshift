//go:build integration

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

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/handler"
	"example.com/backend/examples/messaging/orders/internal/svc"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type config struct {
	service.LocalConfig `yaml:",inline"`
	Peers               struct {
		Catalog service.Peer `yaml:"Catalog"`
	} `yaml:"Peers"`
	Postgres postgres.Config `yaml:"Postgres"`
}

func (c config) Validate() error {
	return c.Peers.Catalog.Validate(c.LocalConfig)
}

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	file, err := service.ParseConfigFlag("orders", "examples/messaging/orders/etc/orders.yaml", os.Args[1:])
	if err == nil {
		err = run(file)
	}
	if err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "orders listen_failed")
		} else {
			reason, ok := configerr.Diagnostic(err)
			if !ok {
				reason = "startup or shutdown failed"
			}
			fmt.Fprintln(os.Stderr, "orders", reason)
		}
		os.Exit(1)
	}
}

func run(file string) (err error) {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := service.Load[config](file)
	if err != nil {
		return err
	}
	orderSvc, err := svc.New(runCtx, c.LocalConfig, c.Peers.Catalog, c.Postgres)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	handler.Register(mux, orderSvc.Drafts, c.MaxBytes, buyer.Access(os.Getenv("ORDERS_ACCESS_FILE")))
	s, err := web.New(c.Server(), mux, web.WithReady(orderSvc.Ready))
	if err != nil {
		return errors.Join(err, orderSvc.Close())
	}
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			return
		}
		err = errors.Join(err, orderSvc.Close())
		slog.Info("orders shutdown", slog.String("phase", "logger_closing"))
	}()
	noticeDone := make(chan struct{})
	stopNotice := context.AfterFunc(runCtx, func() {
		defer close(noticeDone)
		slog.Info("orders shutdown", slog.String("phase", "stopping"))
	})
	serveErr := s.Serve(runCtx)
	if !stopNotice() {
		<-noticeDone
	}
	if serveErr != nil {
		return serveErr
	}
	slog.Info("orders shutdown", slog.String("phase", "users_done"))
	return nil
}
