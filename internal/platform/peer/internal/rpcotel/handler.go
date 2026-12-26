package rpcotel

import (
	"context"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"

	"example.com/backend/internal/platform/peer/internal/rpcstatus"
)

func options(mp metric.MeterProvider, tp trace.TracerProvider) []otelgrpc.Option {
	opts := []otelgrpc.Option{otelgrpc.WithPropagators(propagation.TraceContext{})}
	if mp != nil {
		opts = append(opts, otelgrpc.WithMeterProvider(mp))
	}
	if tp != nil {
		opts = append(opts, otelgrpc.WithTracerProvider(tp))
	}
	return opts
}

func Client(peerName string, mp metric.MeterProvider, tp trace.TracerProvider) stats.Handler {
	peer := attribute.String("rpc.peer", peerName)
	opts := append(options(mp, tp), otelgrpc.WithSpanAttributes(peer), otelgrpc.WithMetricAttributes(peer))
	return clientStatsHandler{redacted{otelgrpc.NewClientHandler(opts...)}}
}

func Server(mp metric.MeterProvider, tp trace.TracerProvider) stats.Handler {
	return serverStatsHandler{redacted{otelgrpc.NewServerHandler(options(mp, tp)...)}}
}

type redacted struct {
	stats.Handler
}

func (h redacted) HandleRPC(ctx context.Context, st stats.RPCStats) {
	switch s := st.(type) {
	case *stats.InHeader:
		if s.LocalAddr != nil || s.RemoteAddr != nil {
			header := *s
			header.LocalAddr, header.RemoteAddr = nil, nil
			st = &header
		}
	case *stats.OutHeader:
		if s.LocalAddr != nil || s.RemoteAddr != nil {
			header := *s
			header.LocalAddr, header.RemoteAddr = nil, nil
			st = &header
		}
	case *stats.End:
		if s.Error != nil {
			end := *s
			end.Error = rpcstatus.Public(s.Error)
			st = &end
		}
	}
	h.Handler.HandleRPC(ctx, st)
}

type clientStatsHandler struct{ redacted }

func (h clientStatsHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		before := len(out)
		out.Delete("traceparent")
		out.Delete("tracestate")
		out.Delete("baggage")
		if len(out) != before {
			ctx = metadata.NewOutgoingContext(ctx, out)
		}
	}
	ctx = h.Handler.TagRPC(ctx, info)
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		if len(out.Get("tracestate")) > 0 || len(out.Get("baggage")) > 0 {
			out.Delete("tracestate")
			out.Delete("baggage")
			ctx = metadata.NewOutgoingContext(ctx, out)
		}
	}
	return ctx
}

type serverStatsHandler struct{ redacted }

func (h serverStatsHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	origMD, hasMD := metadata.FromIncomingContext(ctx)
	extractCtx := ctx
	if hasMD {
		var tpMD metadata.MD
		if vals := origMD.Get("traceparent"); len(vals) > 0 {
			tpMD = metadata.Pairs("traceparent", vals[0])
		}
		extractCtx = metadata.NewIncomingContext(ctx, tpMD)
	}
	ctx = h.Handler.TagRPC(extractCtx, info)
	if hasMD {
		ctx = metadata.NewIncomingContext(ctx, origMD)
	}
	return ctx
}
