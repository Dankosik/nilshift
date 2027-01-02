// Package rpc implements a minimal mutual TLS unary gRPC pricing service
// showing a plain Go operation separated from its gRPC peer transport edge.
package rpc

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/pricingv1"
	"example.com/backend/internal/platform/rpc/peer"
)

const (
	// MinSeats is the minimum accepted seat count for a quote.
	MinSeats int32 = 1
	// MaxSeats is the maximum accepted seat count for a quote.
	MaxSeats int32 = 500
)

var (
	// ErrUnknownPlan indicates a requested plan name is not offered.
	ErrUnknownPlan = errors.New("unknown plan")
	// ErrInvalidSeats indicates a seat count outside [MinSeats, MaxSeats].
	ErrInvalidSeats = errors.New("invalid seat count")
)

// QuoteInput holds the plan and seat count requested for a monthly quote.
type QuoteInput struct {
	Plan  string
	Seats int32
}

// QuoteResult holds the accepted plan, seat count, and monthly price in US cents.
type QuoteResult struct {
	Plan         string
	Seats        int32
	MonthlyCents int64
}

// Quote computes the monthly price in US cents for in without transport dependencies.
func Quote(ctx context.Context, in QuoteInput) (QuoteResult, error) {
	if err := ctx.Err(); err != nil {
		return QuoteResult{}, err
	}
	if in.Seats < MinSeats || in.Seats > MaxSeats {
		return QuoteResult{}, ErrInvalidSeats
	}
	unitCents, ok := planRateCents(in.Plan)
	if !ok {
		return QuoteResult{}, ErrUnknownPlan
	}
	return QuoteResult{
		Plan:         in.Plan,
		Seats:        in.Seats,
		MonthlyCents: unitCents * int64(in.Seats),
	}, nil
}

func planRateCents(plan string) (int64, bool) {
	switch plan {
	case "starter":
		return 1200, true
	case "team":
		return 2500, true
	case "enterprise":
		return 4500, true
	default:
		return 0, false
	}
}

// Handler adapts [Quote] to the unary PricingService gRPC contract and
// requires a verified mTLS peer identity from [peer.Identity].
type Handler struct {
	pricingv1.UnimplementedPricingServiceServer
}

// Quote handles PricingService.Quote unary RPCs.
func (Handler) Quote(ctx context.Context, req *pricingv1.QuoteRequest) (*pricingv1.QuoteResponse, error) {
	if _, ok := peer.Identity(ctx); !ok {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	res, err := Quote(ctx, QuoteInput{
		Plan:  req.GetPlan(),
		Seats: req.GetSeats(),
	})
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, status.FromContextError(err).Err()
		case errors.Is(err, ErrUnknownPlan), errors.Is(err, ErrInvalidSeats):
			return nil, status.Error(codes.InvalidArgument, "invalid quote request")
		default:
			return nil, status.Error(codes.Internal, "internal")
		}
	}
	return &pricingv1.QuoteResponse{
		Plan:         res.Plan,
		Seats:        res.Seats,
		MonthlyCents: res.MonthlyCents,
	}, nil
}

// Register binds [Handler] onto g.
func Register(g *grpc.Server) {
	pricingv1.RegisterPricingServiceServer(g, Handler{})
}

// Methods maps each permitted mTLS peer DNS identity to the unary RPC methods
// it may invoke. Unlisted peers are rejected at startup.
func Methods(peerDNS string) ([]string, bool) {
	switch peerDNS {
	case "checkout.test":
		return []string{pricingv1.PricingService_Quote_FullMethodName}, true
	case "probe.test":
		return nil, true
	default:
		return nil, false
	}
}
