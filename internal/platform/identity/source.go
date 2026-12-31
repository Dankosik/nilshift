package identity

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

type AuthSourceReason string

const (
	AuthSourceUnavailable AuthSourceReason = "source_unavailable"
	AuthSourceTimeout     AuthSourceReason = "source_timeout"
)

var sourceErrors = otelmetric.Bind("example.com/backend/internal/platform/identity", func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("auth_source_errors_total")
})

func AuthSourceFailure(err error) AuthSourceReason {
	switch {
	case errors.Is(err, errSourceTimeout):
		return AuthSourceTimeout
	case errors.Is(err, ErrUnavailable):
		return AuthSourceUnavailable
	default:
		return ""
	}
}

func RecordAuthSourceError(ctx context.Context, reason AuthSourceReason) {
	if reason != AuthSourceUnavailable && reason != AuthSourceTimeout {
		return
	}
	counter, err := sourceErrors()
	if err != nil {
		return
	}
	counter.Add(ctx, 1, metric.WithAttributes(attribute.String("access.reason", string(reason))))
}
