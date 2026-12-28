package clients

import (
	"context"
	"errors"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/quotes/internal/logic"
	"example.com/backend/internal/platform/peer/rpcclient"
)

type Rates struct {
	Client ratesv1.RatesServiceClient
}

func (r Rates) LookupRate(ctx context.Context, tier string) (int64, error) {
	reply, err := rpcclient.Read(ctx, r.Client.GetRate, &ratesv1.GetRateRequest{Tier: new(tier)})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return 0, err
		}
		return 0, logic.ErrUnavailable
	}
	if reply == nil || reply.Tier == nil || reply.GetTier() != tier || reply.RateBps == nil {
		return 0, logic.ErrInvalidReply
	}
	return reply.GetRateBps(), nil
}
