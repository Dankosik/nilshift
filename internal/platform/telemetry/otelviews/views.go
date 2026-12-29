package otelviews

import (
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

func Default() []sdkmetric.View {
	duration := func(name string, keys ...attribute.Key) sdkmetric.View {
		return sdkmetric.NewView(sdkmetric.Instrument{Name: name}, sdkmetric.Stream{
			AttributeFilter: attribute.NewAllowKeysFilter(keys...),
			Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
				Boundaries: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
			},
		})
	}
	return []sdkmetric.View{
		duration("http.server.request.duration",
			semconv.HTTPRequestMethodKey, semconv.HTTPRouteKey,
			semconv.HTTPResponseStatusCodeKey, semconv.ErrorTypeKey,
		),
		duration("rpc.server.call.duration",
			semconv.RPCSystemNameKey, semconv.RPCMethodKey,
			semconv.RPCStatusCodeKey, semconv.ErrorTypeKey,
		),
		duration("rpc.client.call.duration",
			semconv.RPCSystemNameKey, semconv.RPCMethodKey,
			semconv.RPCStatusCodeKey, semconv.ErrorTypeKey, "rpc.peer",
		),
	}
}
