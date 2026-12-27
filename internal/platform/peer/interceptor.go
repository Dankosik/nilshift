package peer

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"example.com/backend/internal/platform/peer/internal/rpcstatus"
	"example.com/backend/internal/platform/peer/rpctls"
)

func clampTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return ctx, nil
	}
	return context.WithTimeout(ctx, timeout)
}

type tapCancelKey struct{}

func withTapTimeout(timeout time.Duration) tap.ServerInHandle {
	return func(ctx context.Context, _ *tap.Info) (context.Context, error) {
		bounded, cancel := clampTimeout(ctx, timeout)
		if cancel == nil {
			return bounded, nil
		}
		return context.WithValue(bounded, tapCancelKey{}, cancel), nil
	}
}

type tapStatsHandler struct {
	stats.Handler
}

func (h tapStatsHandler) HandleRPC(ctx context.Context, st stats.RPCStats) {
	if _, end := st.(*stats.End); end {
		if cancel, ok := ctx.Value(tapCancelKey{}).(context.CancelFunc); ok {
			defer cancel()
		}
	}
	h.Handler.HandleRPC(ctx, st)
}

func disableStream(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
	return status.Error(codes.Unimplemented, "streaming is disabled")
}

func unaryServer(slots chan struct{}, timeout time.Duration, isDraining func() bool, allowedPeers *rpctls.PeerSet) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (reply any, err error) {
		start := time.Now()
		var busy bool
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			busy = true
		}
		defer func() {
			if recover() != nil {
				reply, err = nil, status.Error(codes.Internal, "internal error")
			}
			slog.LogAttrs(ctx, slog.LevelInfo, "rpc",
				slog.String("method", info.FullMethod),
				slog.String("code", status.Code(err).String()),
				slog.Duration("duration", time.Since(start)),
			)
		}()

		if isDraining != nil && isDraining() {
			MarkUncommitted(ctx)
			return nil, status.Error(codes.Unavailable, "shutting down")
		}
		if busy {
			MarkUncommitted(ctx)
			return nil, status.Error(codes.ResourceExhausted, "busy")
		}

		ctx, cancel := clampTimeout(ctx, timeout)
		if cancel != nil {
			defer cancel()
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		ctx, err = authenticatePeer(ctx, allowedPeers)
		if err != nil {
			return nil, err
		}
		reply, err = handle(ctx, req)
		if err != nil {
			return nil, rpcstatus.Public(err)
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return reply, nil
	}
}
