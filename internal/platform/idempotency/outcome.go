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

type Outcome string

const (
	OutcomeCreated      Outcome = "created"
	OutcomeReplayed     Outcome = "replayed"
	OutcomeReplayedRace Outcome = "replayed_race"
	OutcomeMismatch     Outcome = "mismatch"
	OutcomeDenied       Outcome = "denied"
	OutcomeUnknown      Outcome = "unknown"
	OutcomeInProgress   Outcome = "in_progress"
	OutcomeAborted      Outcome = "aborted"
)

func (outcome Outcome) IsReplay() bool {
	return outcome == OutcomeReplayed || outcome == OutcomeReplayedRace
}

func (outcome Outcome) IsSuccess() bool {
	return outcome == OutcomeCreated || outcome.IsReplay()
}

var outcomeCounter = otelmetric.Bind(scopeName, func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("idempotency_outcomes_total")
})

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

func ValidOperation(op string) bool {
	return len(op) <= maxOperationLen && operationName.MatchString(op)
}
