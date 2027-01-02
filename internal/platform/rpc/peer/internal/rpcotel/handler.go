package rpcotel

import (
	"context"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"

	"example.com/backend/internal/platform/rpc/peer/internal/rpcstatus"
	"example.com/backend/internal/platform/telemetry/correlation"
)

func options(mp metric.MeterProvider, tp trace.TracerProvider) []otelgrpc.Option {
	return []otelgrpc.Option{
		otelgrpc.WithPropagators(correlation.TraceparentOnly{}),
		otelgrpc.WithMeterProvider(mp),
		otelgrpc.WithTracerProvider(tp),
	}
}

// Client returns an OpenTelemetry gRPC client stats handler tagged with
// rpc.peer=peerName that strips private trace metadata and forwards only
// redacted End events.
func Client(peerName string, mp metric.MeterProvider, tp trace.TracerProvider) stats.Handler {
	peer := attribute.String("rpc.peer", peerName)
	opts := append(options(mp, tp), otelgrpc.WithSpanAttributes(peer), otelgrpc.WithMetricAttributes(peer))
	return clientStatsHandler{redactedEndHandler{otelgrpc.NewClientHandler(opts...)}}
}

// Server returns an OpenTelemetry gRPC server stats handler that forwards only
// redacted End events to keep peer addresses and private errors out of telemetry.
func Server(mp metric.MeterProvider, tp trace.TracerProvider) stats.Handler {
	return redactedEndHandler{otelgrpc.NewServerHandler(options(mp, tp)...)}
}

type redactedEndHandler struct {
	stats.Handler
}

func (h redactedEndHandler) HandleRPC(ctx context.Context, st stats.RPCStats) {
	end, ok := st.(*stats.End)
	if !ok {
		return
	}
	h.Handler.HandleRPC(ctx, &stats.End{
		Client:    end.Client,
		BeginTime: end.BeginTime,
		EndTime:   end.EndTime,
		Error:     rpcstatus.Public(end.Error),
	})
}

type clientStatsHandler struct{ redactedEndHandler }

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
	return h.Handler.TagRPC(ctx, info)
}
