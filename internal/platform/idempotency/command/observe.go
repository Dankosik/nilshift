package command

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/correlation"
)

// Observation configures structured logging and product-error mapping for Observe.
type Observation struct {
	// LogMessage sets the slog event message (defaults to "command").
	LogMessage string
	// Denied lists additional product errors classified as idempotency.OutcomeDenied.
	Denied []error
	// Unknown optionally maps a product sentinel error to idempotency.OutcomeUnknown
	// for both metrics and structured logs.
	Unknown error
	// TimedOut optionally maps a product sentinel error to the "timeout" log outcome.
	TimedOut error
	// Unavailable optionally maps a product sentinel error to the "unavailable" log outcome.
	Unavailable error
}

// Observe binds scope.Ref() to the correlation context if absent, executes run,
// records idempotency_outcomes_total and a structured info log, and zeroes the
// return value and outcome on non-nil error.
func Observe[T any](
	ctx context.Context,
	scope idempotency.Scope,
	obs Observation,
	run func(context.Context) (T, idempotency.Outcome, error),
) (T, idempotency.Outcome, error) {
	if run == nil {
		var zero T
		return zero, "", ErrInvalid
	}
	if correlation.OperationRef(ctx) == "" {
		ctx = correlation.WithOperationRef(ctx, scope.Ref())
	}
	value, outcome, err := run(ctx)
	observed := obs.classify(outcome, err)
	idempotency.RecordOutcome(ctx, scope.Operation, observed)

	msg := cmp.Or(obs.LogMessage, "command")
	logOutcome := slog.String("op_outcome", obs.logOutcome(observed, err))
	if idempotency.ValidOperation(scope.Operation) {
		slog.LogAttrs(ctx, slog.LevelInfo, msg, logOutcome, slog.String("operation", scope.Operation))
	} else {
		slog.LogAttrs(ctx, slog.LevelInfo, msg, logOutcome)
	}

	if err != nil {
		var zero T
		return zero, "", err
	}
	return value, observed, nil
}

func (obs Observation) classify(outcome idempotency.Outcome, err error) idempotency.Outcome {
	if err == nil {
		if outcome.IsSuccess() {
			return outcome
		}
		return ""
	}
	switch {
	case IsOutcomeUnknown(err), errors.Is(err, obs.Unknown):
		return idempotency.OutcomeUnknown
	case errors.Is(err, postgres.ErrCommitAborted), errors.Is(err, ErrEffectFailed), outcome == idempotency.OutcomeAborted:
		return idempotency.OutcomeAborted
	case obs.isDenied(err):
		return idempotency.OutcomeDenied
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.OutcomeMismatch
	case errors.Is(err, idempotency.ErrInProgress):
		return idempotency.OutcomeInProgress
	default:
		return ""
	}
}

func (obs Observation) isDenied(err error) bool {
	if errors.Is(err, ErrDenied) {
		return true
	}
	return slices.ContainsFunc(obs.Denied, func(target error) bool {
		return errors.Is(err, target)
	})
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

// MapError adapts command and receipt errors for postgres.Observer.MapError:
// postgres.ErrCommitUnknown delegates to postgres.TechnicalOutcome ahead of
// domain errors, idempotency.ErrUnresolved -> (outcome_unknown, unresolved),
// ErrDenied -> (denied, denied), idempotency.ErrMismatch -> (mismatch, mismatch),
// and all other errors fall back to postgres.TechnicalOutcome.
func MapError(ctx context.Context, err error) postgres.Result {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return technicalResult(ctx, err)
	}
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: err}
	case errors.Is(err, ErrDenied):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: err}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: err}
	default:
		return technicalResult(ctx, err)
	}
}

func technicalResult(ctx context.Context, err error) postgres.Result {
	_, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
}
