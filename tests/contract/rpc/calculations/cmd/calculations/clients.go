package main

import (
	"context"
	"errors"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/contract/rpc/calculations/internal/logic"
	"example.com/backend/tests/contract/rpc/gen/catalogv1"
	"example.com/backend/tests/contract/rpc/gen/ratesv1"
)

type config struct {
	managedhttp.Config `yaml:",inline"`
	Peers              struct {
		Rates   service.Peer `yaml:"Rates"`
		Catalog service.Peer `yaml:"Catalog"`
	} `yaml:"Peers"`
}

func (c config) Validate() error {
	if c.Peers.Rates.Target == c.Peers.Catalog.Target {
		return configerr.New("calculations").Field("Peers", configerr.Conflict)
	}
	return errors.Join(c.Peers.Rates.Validate(c.LocalConfig), c.Peers.Catalog.Validate(c.LocalConfig))
}

type serviceContext struct {
	Rates   ratesv1.RatesServiceClient
	Catalog catalogv1.CatalogServiceClient
}

func (s *serviceContext) rate(ctx context.Context, tier string) (int64, error) {
	r, err := rpcclient.Read(ctx, s.Rates.GetRate, &ratesv1.GetRateRequest{Tier: &tier})
	if err != nil {
		return 0, lookupError(err)
	}
	if r.GetTier() != tier || r.RateBps == nil {
		return 0, logic.ErrInvalidReply
	}
	return r.GetRateBps(), nil
}

func (s *serviceContext) amount(ctx context.Context, product string) (int64, error) {
	r, err := rpcclient.Read(ctx, s.Catalog.GetOffer, &catalogv1.GetOfferRequest{ProductId: product})
	if err != nil {
		return 0, lookupError(err)
	}
	if r.GetProductId() != product || r.AmountMinor == nil || r.GetCurrency() != "USD" || r.GetOfferRevision() < 1 {
		return 0, logic.ErrInvalidReply
	}
	return r.GetAmountMinor(), nil
}

func lookupError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	switch status.Code(err) {
	case codes.Unavailable:
		return logic.ErrUnavailable
	case codes.NotFound:
		return web.StatusError(http.StatusNotFound)
	case codes.Aborted, codes.FailedPrecondition:
		return web.StatusError(http.StatusConflict)
	default:
		return logic.ErrInvalidReply
	}
}
