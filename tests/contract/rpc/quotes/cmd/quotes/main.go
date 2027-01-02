package main

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peerclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/managedhttp"
	"example.com/backend/tests/contract/rpc/gen/ratesv1"
	"example.com/backend/tests/contract/rpc/quotes/internal/api"
)

type config struct {
	managedhttp.Config `yaml:",inline"`
	Peers              struct {
		Rates service.Peer `yaml:"Rates"`
	} `yaml:"Peers"`
}

func (c config) Validate() error {
	return c.Peers.Rates.Validate(c.LocalConfig)
}

func main() {
	managedhttp.MainLocal("quotes", "tests/contract/rpc/quotes/etc/quotes.yaml", mount)
}

func mount(mux *http.ServeMux, c config, life *proc.Scope) error {
	rates, err := peerclient.Local(life, c.LocalConfig, "rates", c.Peers.Rates, peerclient.Required)
	if err != nil {
		return err
	}
	api.HandlerWithOptions(server{c.MaxBytes, ratesv1.NewRatesServiceClient(rates)}, api.StdHTTPServerOptions{
		BaseRouter: mux, ErrorHandlerFunc: web.BindingError,
	})
	return nil
}

type server struct {
	limit  int64
	client ratesv1.RatesServiceClient
}

func (s server) CreateQuote(w http.ResponseWriter, r *http.Request) {
	req, ok := web.Decode[api.QuoteRequest](w, r, s.limit)
	if !ok {
		return
	}
	if req.Source == nil || req.Tier == nil || req.AmountCents == nil || *req.AmountCents < 0 || *req.AmountCents > 1_000_000_000 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	out := api.QuoteResponse{Source: *req.Source, Tier: *req.Tier, AmountCents: *req.AmountCents}
	if out.Source == "local" && out.Tier == "free" {
		web.JSON(w, http.StatusOK, out)
		return
	}
	if out.Source != "remote" || (out.Tier != "standard" && out.Tier != "priority") {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	rate, err := rpcclient.Read(r.Context(), s.client.GetRate, &ratesv1.GetRateRequest{Tier: req.Tier})
	switch {
	case errors.Is(err, context.Canceled):
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	case err != nil:
		web.Problem(w, http.StatusServiceUnavailable)
	case rate.GetTier() != out.Tier || rate.GetRateBps() < 1 || rate.GetRateBps() > 10_000:
		web.Problem(w, http.StatusBadGateway)
	default:
		out.RateBps = rate.GetRateBps()
		out.FeeCents = out.AmountCents * out.RateBps / 10_000
		web.JSON(w, http.StatusOK, out)
	}
}
