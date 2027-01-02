package idempotency

import (
	"context"
	"regexp"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

const (
	scopeName       = "example.com/backend/internal/platform/idempotency"
	maxOperationLen = 64
)

// Outcome classifies the result of an idempotent command for metrics and callers.
type Outcome string

const (
	// OutcomeCreated indicates the attempt won election and committed new state.
	OutcomeCreated Outcome = "created"
	// OutcomeReplayed indicates an existing decision was returned from lookup.
	OutcomeReplayed Outcome = "replayed"
	// OutcomeReplayedRace indicates a concurrent winner's decision was returned after write conflict.
	OutcomeReplayedRace Outcome = "replayed_race"
	// OutcomeMismatch indicates the key was reused with different intent.
	OutcomeMismatch Outcome = "mismatch"
	// OutcomeDenied indicates authorization failed before or during replay.
	OutcomeDenied Outcome = "denied"
	// OutcomeUnknown indicates the commit or stored receipt outcome could not be confirmed.
	OutcomeUnknown Outcome = "unknown"
	// OutcomeInProgress indicates a matching operation is still executing.
	OutcomeInProgress Outcome = "in_progress"
	// OutcomeAborted indicates the write or a mandatory effect failed and rolled back.
	OutcomeAborted Outcome = "aborted"
)

// IsReplay reports whether outcome recovered an earlier winning decision.
func (outcome Outcome) IsReplay() bool {
	return outcome == OutcomeReplayed || outcome == OutcomeReplayedRace
}

// IsSuccess reports whether outcome completed with a confirmed decision (created or replayed).
func (outcome Outcome) IsSuccess() bool {
	return outcome == OutcomeCreated || outcome.IsReplay()
}

var outcomeCounter = otelmetric.Bind(scopeName, func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("idempotency_outcomes_total")
})

// RecordOutcome increments idempotency_outcomes_total when operation and
// outcome are valid; invalid values are silently dropped to bound cardinality.
func RecordOutcome(ctx context.Context, operation string, outcome Outcome) {
	if !ValidOperation(operation) || !validOutcome(outcome) {
		return
	}
	counter, err := outcomeCounter()
	if err != nil {
		return
	}
	counter.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("operation", operation),
		attribute.String("op_outcome", string(outcome)),
	)))
}

func validOutcome(outcome Outcome) bool {
	if outcome.IsSuccess() {
		return true
	}
	switch outcome {
	case OutcomeMismatch, OutcomeDenied, OutcomeUnknown, OutcomeInProgress, OutcomeAborted:
		return true
	default:
		return false
	}
}

var operationName = regexp.MustCompile(`^[a-z][a-z0-9]*([._-][a-z0-9]+)*$`)

// ValidOperation reports whether op is a bounded lowercase identifier
// (1-64 chars, segments separated by '.', '_', or '-').
func ValidOperation(op string) bool {
	return len(op) <= maxOperationLen && operationName.MatchString(op)
}
