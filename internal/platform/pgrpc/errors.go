package pgrpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
)

type Errors struct {
	TimedOut, Unavailable error
}

func outcomeUnknown() error {
	return status.Error(codes.Internal, "outcome_unknown")
}

func (e Errors) TransactionError(ctx context.Context, err error, reject func(error) error) error {
	if err == nil {
		return nil
	}
	if command.IsOutcomeUnknown(err) {
		return outcomeUnknown()
	}
	if reject != nil {
		if rejection := reject(err); rejection != nil {
			return rejection
		}
	}
	if cause := ctx.Err(); cause != nil {
		if errors.Is(cause, context.DeadlineExceeded) {
			peer.MarkUncommitted(ctx)
		}
		return status.FromContextError(cause).Err()
	}
	peer.MarkUncommitted(ctx)
	return e.classify(ctx, err)
}

func (e Errors) ReadError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return e.classify(ctx, err)
}

func (e Errors) classify(ctx context.Context, err error) error {
	kind, _ := postgres.Classify(ctx, err)
	aborted := errors.Is(err, postgres.ErrCommitAborted)
	switch {
	case kind == postgres.Canceled && !aborted:
		return status.Error(codes.Canceled, "canceled")
	case kind == postgres.Timeout || errors.Is(err, e.TimedOut):
		return status.Error(codes.DeadlineExceeded, "timeout")
	case kind == postgres.Unavailable || kind == postgres.Target || aborted || errors.Is(err, e.Unavailable):
		return status.Error(codes.Unavailable, "dependency_unavailable")
	default:
		return status.Error(codes.Internal, "internal")
	}
}
