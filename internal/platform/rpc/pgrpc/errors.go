// Package pgrpc maps PostgreSQL read and transaction errors to public gRPC
// status codes while preserving unknown commit outcomes and marking confirmed
// uncommitted write failures.
package pgrpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/rpc/peer"
)

// Errors configures optional domain sentinel errors matched during PostgreSQL
// error classification.
type Errors struct {
	// TimedOut and Unavailable match sentinel errors mapped to
	// [codes.DeadlineExceeded] and [codes.Unavailable], respectively.
	TimedOut, Unavailable error
}

// TransactionError maps a transactional write error into a gRPC status error.
// If [command.IsOutcomeUnknown](err) is true, it returns [codes.Internal]
// ("outcome_unknown") without setting the uncommitted trailer so callers
// preserve commit ambiguity. Otherwise it delegates to reject first (when
// non-nil), then handles ctx.Err() (marking uncommitted on deadline expiry),
// and finally marks the call uncommitted via [peer.MarkUncommitted] before
// classifying PostgreSQL and sentinel errors.
func (e Errors) TransactionError(ctx context.Context, err error, reject func(error) error) error {
	if err == nil {
		return nil
	}
	if command.IsOutcomeUnknown(err) {
		return status.Error(codes.Internal, "outcome_unknown")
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

// ReadError maps a read-only database error into a gRPC status error from
// ctx.Err() or PostgreSQL/sentinel classification without modifying
// write-outcome trailers.
func (e Errors) ReadError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if cause := ctx.Err(); cause != nil {
		return status.FromContextError(cause).Err()
	}
	return e.classify(ctx, err)
}

func (e Errors) classify(ctx context.Context, err error) error {
	kind, _ := postgres.Classify(ctx, err)
	aborted := errors.Is(err, postgres.ErrCommitAborted) || errors.Is(err, command.ErrEffectFailed)
	switch {
	case kind == postgres.Canceled && !aborted:
		return status.Error(codes.Canceled, "canceled")
	case kind == postgres.Timeout || errors.Is(err, e.TimedOut):
		return status.Error(codes.DeadlineExceeded, "timeout")
	case kind == postgres.Unavailable, kind == postgres.Target, aborted, errors.Is(err, e.Unavailable):
		return status.Error(codes.Unavailable, "dependency_unavailable")
	default:
		return status.Error(codes.Internal, "internal")
	}
}
