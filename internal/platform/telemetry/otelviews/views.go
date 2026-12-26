package otelviews

import (
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

func Default() []sdkmetric.View {
	buckets := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	return []sdkmetric.View{
		sdkmetric.NewView(
			sdkmetric.Instrument{Name: "http.server.request.duration"},
			sdkmetric.Stream{
				AttributeFilter: attribute.NewAllowKeysFilter(
					semconv.HTTPRequestMethodKey,
					semconv.HTTPRouteKey,
					semconv.HTTPResponseStatusCodeKey,
					semconv.ErrorTypeKey,
				),
				Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
					Boundaries: buckets,
				},
			},
		),
		sdkmetric.NewView(
			sdkmetric.Instrument{Name: "rpc.server.call.duration"},
			sdkmetric.Stream{
				AttributeFilter: attribute.NewAllowKeysFilter(
					semconv.RPCSystemNameKey,
					semconv.RPCMethodKey,
					semconv.RPCStatusCodeKey,
					semconv.ErrorTypeKey,
				),
				Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
					Boundaries: buckets,
				},
			},
		),
		sdkmetric.NewView(
			sdkmetric.Instrument{Name: "rpc.client.call.duration"},
			sdkmetric.Stream{
				AttributeFilter: attribute.NewAllowKeysFilter(
					semconv.RPCSystemNameKey,
					semconv.RPCMethodKey,
					semconv.RPCStatusCodeKey,
					semconv.ErrorTypeKey,
					attribute.Key("rpc.peer"),
				),
				Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
					Boundaries: buckets,
				},
			},
		),
	}
}
