package peer

import (
	"context"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	writeOutcomeTrailer = "write-outcome"
	outcomeUncommitted  = "uncommitted"
)

func MarkUncommitted(ctx context.Context) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs(writeOutcomeTrailer, outcomeUncommitted))
}

func Uncommitted(trailer metadata.MD) bool {
	return slices.Contains(trailer.Get(writeOutcomeTrailer), outcomeUncommitted)
}
