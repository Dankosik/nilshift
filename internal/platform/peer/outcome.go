package peer

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"example.com/backend/internal/platform/peer/internal/rpcstatus"
)

func MarkUncommitted(ctx context.Context) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs(rpcstatus.WriteOutcomeTrailer, rpcstatus.OutcomeUncommitted))
}

func Uncommitted(trailer metadata.MD) bool {
	return rpcstatus.Uncommitted(trailer)
}
