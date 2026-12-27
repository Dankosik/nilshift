package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"example.com/backend/examples/rpc/calculations/internal/logic"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peerclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/web"
)

func main() {
	managedhttp.MainLocal("calculations", "examples/rpc/calculations/etc/calculations.yaml", mount)
}

func mount(mux *http.ServeMux, c config, life *proc.Scope) error {
	rates, err := peerclient.Local(life, c.LocalConfig, "rates", c.Peers.Rates)
	if err != nil {
		return err
	}
	catalog, err := peerclient.Local(life, c.LocalConfig, "catalog", c.Peers.Catalog)
	if err != nil {
		return err
	}
	if err := life.Require(peerclient.Health(rates)); err != nil {
		return err
	}
	clients := serviceContext{Rates: ratesv1.NewRatesServiceClient(rates), Catalog: catalogv1.NewCatalogServiceClient(catalog)}
	calc := logic.Calculator{Rate: clients.rate, Amount: clients.amount}
	mux.HandleFunc("POST /final", handler(c.MaxBytes, calc.Final))
	mux.HandleFunc("POST /preview", handler(c.MaxBytes, calc.Preview))
	return nil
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
