//go:build integration

package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/messaging/orders/integration/buyer"
	"example.com/backend/tests/messaging/orders/internal/handler"
	"example.com/backend/tests/messaging/orders/internal/svc"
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
	service.RunConfigured("orders", "tests/messaging/orders/etc/orders.yaml", run, func(err error) string {
		return service.LocalStartupReason(err, web.ErrListen)
	})
}

func run(runCtx context.Context, c config) (err error) {
	orderSvc, err := svc.New(runCtx, c.LocalConfig, c.Peers.Catalog, c.Postgres)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	handler.Register(mux, orderSvc.Drafts, c.MaxBytes, buyer.Access(os.Getenv("ORDERS_ACCESS_FILE")))
	s, err := web.New(web.LocalServer(c.LocalConfig), mux, web.WithReady(orderSvc.Ready))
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
