package peer

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"example.com/backend/internal/platform/rpc/peer/internal/rpcstatus"
)

// MarkUncommitted attaches the write-outcome=uncommitted gRPC trailer to ctx
// to prove to the caller that the RPC failed before committing any write.
func MarkUncommitted(ctx context.Context) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs(rpcstatus.WriteOutcomeTrailer, rpcstatus.OutcomeUncommitted))
}

// Uncommitted reports whether trailer carries an unambiguous
// write-outcome=uncommitted marker set by the server.
func Uncommitted(trailer metadata.MD) bool {
	return rpcstatus.Uncommitted(trailer)
}
