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

	"example.com/backend/examples/rpc/calculations/internal/logic"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	file, err := service.ParseConfigFlag("calculations", "examples/rpc/calculations/etc/calculations.yaml", os.Args[1:])
	if err == nil {
		err = run(file)
	}
	if err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "calculations listen_failed")
		} else {
			reason, ok := configerr.Diagnostic(err)
			if !ok {
				reason = "startup or shutdown failed"
			}
			fmt.Fprintln(os.Stderr, "calculations", reason)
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
	var clients serviceContext
	if err := clients.connect(c); err != nil {
		return err
	}
	calc := logic.Calculator{Rate: clients.rate, Amount: clients.amount}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /final", handler(c.MaxBytes, calc.Final))
	mux.HandleFunc("POST /preview", handler(c.MaxBytes, calc.Preview))
	server, err := web.New(c.Server(), mux, web.WithReady(clients.ready))
	if err != nil {
		return errors.Join(err, clients.close())
	}
	defer func() {
		if !errors.Is(err, web.ErrDrainTimeout) {
			err = errors.Join(err, clients.close())
		}
	}()
	return server.Serve(runCtx)
}

func handler(limit int64, calculate func(context.Context, string, string) (logic.Result, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Tier      string `json:"tier"`
			ProductID string `json:"product_id"`
		}
		if !web.Decode(w, r, limit, &req) {
			return
		}
		reads, cancel := rpcclient.WithReserve(r.Context(), budget.CallerReserve)
		defer cancel()
		result, err := calculate(reads, req.Tier, req.ProductID)
		if err == nil {
			err = r.Context().Err()
		}
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			web.Problem(w, http.StatusGatewayTimeout)
		case errors.Is(err, logic.ErrInvalidRequest):
			web.Problem(w, http.StatusBadRequest)
		case errors.Is(err, logic.ErrInvalidReply):
			web.Problem(w, http.StatusBadGateway)
		case errors.Is(err, logic.ErrUnavailable):
			web.DependencyUnavailable(w)
		case err != nil:
			web.Error(w, err)
		default:
			if result.Missing == "catalog" {
				slog.WarnContext(r.Context(), "degraded response", slog.String("degraded", "catalog_missing"))
			}
			web.JSON(w, http.StatusOK, result)
		}
	}
}
