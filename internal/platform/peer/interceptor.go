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

type tapCancelKey struct{}

func withTapTimeout(timeout time.Duration) tap.ServerInHandle {
	return func(ctx context.Context, _ *tap.Info) (context.Context, error) {
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
			return ctx, nil
		}
		bounded, cancel := context.WithTimeout(ctx, timeout)
		return context.WithValue(bounded, tapCancelKey{}, cancel), nil
	}
}

type tapStatsHandler struct {
	stats.Handler
}

type rpcCompletionKey struct{}

type rpcCompletion struct {
	slots chan struct{}
}

func (c *rpcCompletion) finish(ctx context.Context, end *stats.End) {
	defer c.release()
	if method, ok := grpc.Method(ctx); ok {
		slog.LogAttrs(ctx, slog.LevelInfo, "rpc",
			slog.String("method", method),
			slog.String("code", status.Code(end.Error).String()),
			slog.Duration("duration", end.EndTime.Sub(end.BeginTime)),
		)
	}
}

func (c *rpcCompletion) release() {
	if c.slots != nil {
		<-c.slots
	}
}

func (h tapStatsHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return context.WithValue(h.Handler.TagRPC(ctx, info), rpcCompletionKey{}, new(rpcCompletion))
}

func (h tapStatsHandler) HandleRPC(ctx context.Context, st stats.RPCStats) {
	if end, ok := st.(*stats.End); ok {
		if cancel, ok := ctx.Value(tapCancelKey{}).(context.CancelFunc); ok {
			defer cancel()
		}
		ctx.Value(rpcCompletionKey{}).(*rpcCompletion).finish(ctx, end)
	}
	h.Handler.HandleRPC(ctx, st)
}

func disableStream(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
	return status.Error(codes.Unimplemented, "streaming is disabled")
}

func unaryServer(slots chan struct{}, isDraining func() bool, allowedPeers *rpctls.PeerSet) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (reply any, err error) {
		var busy bool
		select {
		case slots <- struct{}{}:
			ctx.Value(rpcCompletionKey{}).(*rpcCompletion).slots = slots
		default:
			busy = true
		}
		defer func() {
			if recover() != nil {
				reply, err = nil, status.Error(codes.Internal, "internal error")
			}
		}()

		if isDraining != nil && isDraining() {
			MarkUncommitted(ctx)
			return nil, status.Error(codes.Unavailable, "shutting down")
		}
		if busy {
			MarkUncommitted(ctx)
			return nil, status.Error(codes.ResourceExhausted, "busy")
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
