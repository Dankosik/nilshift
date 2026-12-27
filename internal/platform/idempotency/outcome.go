package idempotency

import (
	"context"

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

func ValidOperation(op string) bool {
	if op == "" || len(op) > maxOperationLen {
		return false
	}
	if op[0] < 'a' || op[0] > 'z' {
		return false
	}
	prevSep := false
	for i := 1; i < len(op); i++ {
		c := op[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'):
			prevSep = false
		case c == '.' || c == '_' || c == '-':
			if prevSep {
				return false
			}
			prevSep = true
		default:
			return false
		}
	}
	return !prevSep
}
