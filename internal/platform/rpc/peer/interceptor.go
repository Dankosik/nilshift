package peer

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"example.com/backend/internal/platform/rpc/peer/internal/rpcstatus"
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

type handlerOutcomeKey struct{}

type handlerOutcome struct {
	code codes.Code
}

func recordHandlerCode(ctx context.Context, code codes.Code) {
	if outcome, ok := ctx.Value(handlerOutcomeKey{}).(*handlerOutcome); ok {
		outcome.code = code
	}
}

func handlerCodeDiffers(ctx context.Context, endCode codes.Code) bool {
	outcome, ok := ctx.Value(handlerOutcomeKey{}).(*handlerOutcome)
	return ok && outcome.code != endCode
}

type serverStatsHandler struct {
	stats.Handler
	unary unaryMethodSet
}

func (h serverStatsHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if !h.unary.contains(info.FullMethodName) {
		info = &stats.RPCTagInfo{FullMethodName: "/_OTHER"}
	} else {
		ctx = context.WithValue(ctx, handlerOutcomeKey{}, &handlerOutcome{})
	}
	return h.Handler.TagRPC(ctx, info)
}

func (h serverStatsHandler) HandleRPC(ctx context.Context, st stats.RPCStats) {
	if end, ok := st.(*stats.End); ok {
		if cancel, ok := ctx.Value(tapCancelKey{}).(context.CancelFunc); ok {
			defer cancel()
		}
		logTransportFailure(ctx, end)
	}
	h.Handler.HandleRPC(ctx, st)
}

func logTransportFailure(ctx context.Context, end *stats.End) {
	if end.Error == nil {
		return
	}
	endCode := status.Code(end.Error)
	if !handlerCodeDiffers(ctx, endCode) {
		return
	}
	method, _ := grpc.Method(ctx)
	slog.LogAttrs(ctx, slog.LevelInfo, "rpc transport failure",
		slog.String("method", method),
		slog.String("grpc_code", endCode.String()),
		slog.Duration("duration", end.EndTime.Sub(end.BeginTime)),
	)
}

func disableStream(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
	return rejectUnsupported(srv, stream)
}

func rejectUnsupported(_ any, stream grpc.ServerStream) error {
	slog.LogAttrs(stream.Context(), slog.LevelInfo, "rpc",
		slog.String("method", "_OTHER"),
		slog.String("handler_code", codes.Unimplemented.String()),
	)
	return status.Error(codes.Unimplemented, "unsupported RPC")
}

func logUnaryCompletion(ctx context.Context, method string, code codes.Code, start time.Time) {
	recordHandlerCode(ctx, code)
	slog.LogAttrs(ctx, slog.LevelInfo, "rpc",
		slog.String("method", method),
		slog.String("handler_code", code.String()),
		slog.Duration("duration", time.Since(start)),
	)
}

func unaryServer(slots chan struct{}, isDraining func() bool) grpc.UnaryServerInterceptor {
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
			logUnaryCompletion(ctx, info.FullMethod, status.Code(err), start)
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
			if errors.Is(cause, context.DeadlineExceeded) {
				MarkUncommitted(ctx)
			}
			return nil, status.FromContextError(cause).Err()
		}

		reply, err = handle(ctx, req)
		if err != nil {
			return nil, rpcstatus.Public(err)
		}
		if cause := ctx.Err(); cause != nil {
			return nil, status.FromContextError(cause).Err()
		}
		return reply, nil
	}
}
