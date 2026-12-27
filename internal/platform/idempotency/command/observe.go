package command

import (
	"cmp"
	"context"
	"errors"
	"log/slog"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/correlation"
)

var ErrEffectFailed = errors.New("mandatory command effect failed")

type Observation struct {
	LogMessage                     string
	Denied                         []error
	Unknown, TimedOut, Unavailable error
}

func Observe[T any](ctx context.Context, scope idempotency.Scope, obs Observation, run func(context.Context) (T, idempotency.Outcome, error)) (T, idempotency.Outcome, error) {
	if run == nil {
		var zero T
		return zero, "", ErrInvalid
	}
	if correlation.OperationRef(ctx) == "" {
		ctx = correlation.WithOperationRef(ctx, scope.Ref())
	}
	value, outcome, err := run(ctx)
	if err != nil {
		failure := obs.ErrorOutcome(err)
		if failure == "" && outcome == idempotency.OutcomeAborted {
			failure = outcome
		}
		outcome = failure
		var zero T
		value = zero
	} else if outcome != idempotency.OutcomeCreated && outcome != idempotency.OutcomeReplayed && outcome != idempotency.OutcomeReplayedRace {
		outcome = ""
	}
	idempotency.RecordOutcome(ctx, scope.Operation, outcome)
	attrs := []slog.Attr{slog.String("op_outcome", obs.logOutcome(outcome, err))}
	if idempotency.ValidOperation(scope.Operation) {
		attrs = append(attrs, slog.String("operation", scope.Operation))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, cmp.Or(obs.LogMessage, "command"), attrs...)
	if err != nil {
		return value, "", err
	}
	return value, outcome, nil
}

func (obs Observation) logOutcome(outcome idempotency.Outcome, err error) string {
	switch {
	case outcome != "":
		return string(outcome)
	case err == nil:
		return "ok"
	case errors.Is(err, obs.TimedOut), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, obs.Unavailable):
		return "unavailable"
	default:
		return "failed"
	}
}

func (obs Observation) ErrorOutcome(err error) idempotency.Outcome {
	switch {
	case err == nil:
		return ""
	case IsOutcomeUnknown(err), errors.Is(err, obs.Unknown):
		return idempotency.OutcomeUnknown
	case errors.Is(err, postgres.ErrCommitAborted):
		return idempotency.OutcomeAborted
	}
	for _, denied := range obs.Denied {
		if errors.Is(err, denied) {
			return idempotency.OutcomeDenied
		}
	}
	switch {
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.OutcomeMismatch
	case errors.Is(err, idempotency.ErrInProgress):
		return idempotency.OutcomeInProgress
	default:
		return ""
	}
}
