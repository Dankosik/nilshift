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
	unaryMethods map[string]bool
}

type handlerStatusKey struct{}

func (h tapStatsHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if !h.unaryMethods[info.FullMethodName] {
		info = &stats.RPCTagInfo{FullMethodName: "/_OTHER"}
	} else {
		ctx = context.WithValue(ctx, handlerStatusKey{}, new(codes.Code))
	}
	return h.Handler.TagRPC(ctx, info)
}

func (h tapStatsHandler) HandleRPC(ctx context.Context, st stats.RPCStats) {
	if end, ok := st.(*stats.End); ok {
		if cancel, ok := ctx.Value(tapCancelKey{}).(context.CancelFunc); ok {
			defer cancel()
		}
		if recorded, ok := ctx.Value(handlerStatusKey{}).(*codes.Code); ok && end.Error != nil && *recorded != status.Code(end.Error) {
			method, _ := grpc.Method(ctx)
			slog.LogAttrs(ctx, slog.LevelInfo, "rpc transport failure",
				slog.String("method", method),
				slog.String("grpc_code", status.Code(end.Error).String()),
				slog.Duration("duration", end.EndTime.Sub(end.BeginTime)),
			)
		}
	}
	h.Handler.HandleRPC(ctx, st)
}

func disableStream(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
	return rejectUnsupported(srv, stream)
}

func rejectUnsupported(_ any, stream grpc.ServerStream) error {
	slog.InfoContext(stream.Context(), "rpc", "method", "_OTHER", "handler_code", codes.Unimplemented.String())
	return status.Error(codes.Unimplemented, "unsupported RPC")
}

func unaryServer(slots chan struct{}, isDraining func() bool, allowedPeers *rpctls.PeerSet) grpc.UnaryServerInterceptor {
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
			if recorded, ok := ctx.Value(handlerStatusKey{}).(*codes.Code); ok {
				*recorded = status.Code(err)
			}
			slog.LogAttrs(ctx, slog.LevelInfo, "rpc",
				slog.String("method", info.FullMethod),
				slog.String("handler_code", status.Code(err).String()),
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

		if cause := ctx.Err(); cause != nil {
			if cause == context.DeadlineExceeded {
				MarkUncommitted(ctx)
			}
			return nil, status.FromContextError(cause).Err()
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
