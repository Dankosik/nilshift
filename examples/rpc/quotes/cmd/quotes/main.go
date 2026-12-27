package main

import (
	"net/http"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/quotes/internal/config"
	"example.com/backend/examples/rpc/quotes/internal/handler"
	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/peerclient"
	"example.com/backend/internal/platform/proc"
)

func main() {
	managedhttp.MainLocal("quotes", "examples/rpc/quotes/etc/quotes.yaml", mount)
}

func mount(mux *http.ServeMux, c config.Config, life *proc.Scope) error {
	rates, err := peerclient.Local(life, c.LocalConfig, "rates", c.Peers.Rates)
	if err != nil {
		return err
	}
	if err := life.Require(peerclient.Health(rates)); err != nil {
		return err
	}
	handler.Mount(mux, c.MaxBytes, ratesv1.NewRatesServiceClient(rates))
	return nil
}
