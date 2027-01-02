// Package otelviews provides Layer 1 OpenTelemetry metric SDK views for
// standard HTTP and RPC latency histograms without linking OTLP exporters.
package otelviews

import (
	"slices"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/semconv/v1.45.0/httpconv"
	"go.opentelemetry.io/otel/semconv/v1.45.0/rpcconv"
)

const rpcPeerKey = attribute.Key("rpc.peer")

var durationBoundaries = [...]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Default returns explicit-bucket histogram views (5 ms to 10 s) with strict
// attribute allowlists for http.server.request.duration,
// rpc.server.call.duration, and rpc.client.call.duration to bound cardinality.
func Default() []sdkmetric.View {
	return []sdkmetric.View{
		durationView(httpconv.ServerRequestDuration{}.Name(),
			semconv.HTTPRequestMethodKey, semconv.HTTPRouteKey,
			semconv.HTTPResponseStatusCodeKey, semconv.ErrorTypeKey,
		),
		durationView(rpcconv.ServerCallDuration{}.Name(),
			semconv.RPCSystemNameKey, semconv.RPCMethodKey,
			semconv.RPCStatusCodeKey, semconv.ErrorTypeKey,
		),
		durationView(rpcconv.ClientCallDuration{}.Name(),
			semconv.RPCSystemNameKey, semconv.RPCMethodKey,
			semconv.RPCStatusCodeKey, semconv.ErrorTypeKey, rpcPeerKey,
		),
	}
}

func durationView(name string, keys ...attribute.Key) sdkmetric.View {
	return sdkmetric.NewView(sdkmetric.Instrument{Name: name}, sdkmetric.Stream{
		AttributeFilter: attribute.NewAllowKeysFilter(keys...),
		Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
			Boundaries: slices.Clone(durationBoundaries[:]),
		},
	})
}
