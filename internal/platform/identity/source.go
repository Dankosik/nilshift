package identity

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

// AuthSourceReason labels an upstream identity-provider availability failure.
type AuthSourceReason string

const (
	// AuthSourceUnavailable indicates the identity provider or JWKS source failed or was unreachable.
	AuthSourceUnavailable AuthSourceReason = "source_unavailable"
	// AuthSourceTimeout indicates fetching OIDC metadata or JWKS timed out.
	AuthSourceTimeout AuthSourceReason = "source_timeout"
)

var sourceErrors = otelmetric.Bind("example.com/backend/internal/platform/identity", func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("auth_source_errors_total")
})

// AuthSourceFailure maps an ErrUnavailable or timeout error to its
// AuthSourceReason, returning "" for non-source errors such as invalid tokens.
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

// RecordAuthSourceError increments auth_source_errors_total for a recognized
// AuthSourceReason; unknown reasons are ignored.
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
