package jobs

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/jobs/enqueue"
	jobtelemetry "example.com/backend/internal/platform/jobs/internal/telemetry"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/telemetry/correlation"
)

var (
	errFailed         = errors.New("job_failed")
	errPanic          = errors.New("job_panic")
	errCommitUnknown  = errors.New("job_commit_unknown")
	errTargetRejected = errors.New("job_target_rejected")
	errDBUnavailable  = errors.New("job_db_unavailable")
	errDBTimeout      = errors.New("job_db_timeout")
	errRemoteCancel   = errors.New("job_cancelled_remotely")
)

type attemptOutcome string

const (
	outcomeSuccess     attemptOutcome = "success"
	outcomeFailed      attemptOutcome = "failed"
	outcomePanic       attemptOutcome = "panic"
	outcomeCancelled   attemptOutcome = "cancelled"
	outcomeSnoozed     attemptOutcome = "snoozed"
	outcomeInterrupted attemptOutcome = "interrupted"
)

type attemptResult struct {
	outcome attemptOutcome
	reason  string
	err     error
	failed  bool
}

type cancelledFailure struct {
	Attempt int    `json:"attempt"`
	Reason  string `json:"reason"`
}

// ReasonError may be implemented by job errors to supply a safe,
// low-cardinality reason token matching ^[a-z0-9][a-z0-9_-]{0,63}$ for spans,
// metrics, and River error records instead of the generic "job_failed" token.
type ReasonError interface {
	error
	JobReason() string
}

type safeTokenError string

func (e safeTokenError) Error() string { return string(e) }

var reasonPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

func guardAttempt(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) error {
	if err := enqueue.GuardAttempt(ctx, job); err != nil {
		return err
	}
	return next(ctx)
}

func observeAttempt(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) (err error) {
	start := time.Now()
	var meta enqueue.TraceMetadata
	if len(job.Metadata) > 0 {
		_ = json.Unmarshal(job.Metadata, &meta)
	}
	ctx = correlation.WithOperationRef(ctx, meta.OperationRef)
	spanCtx, span := startJobSpan(ctx, job, meta.Traceparent, correlation.OperationRef(ctx))
	defer func() {
		result := attemptResult{outcome: outcomeSuccess}
		if recover() != nil {
			result = attemptWithError(outcomePanic, errPanic)
		} else if err != nil {
			result = classifyFailure(spanCtx, err)
		}
		err = result.err
		if result.failed && result.outcome == outcomeCancelled && isRemotelyCancelled(spanCtx) {
			failure := cancelledFailure{Attempt: job.Attempt, Reason: result.reason}
			if setErr := river.MetadataSet(spanCtx, "cancelled_failure", failure); setErr != nil {
				slog.ErrorContext(spanCtx, "river cancellation metadata unavailable", "job_id", job.ID)
			}
		}
		result.record(spanCtx, job, span, start)
	}()
	return next(spanCtx)
}

func (result attemptResult) record(ctx context.Context, job *rivertype.JobRow, span trace.Span, start time.Time) {
	exhausted := job.MaxAttempts > 0 && job.Attempt >= job.MaxAttempts &&
		(result.outcome == outcomeFailed || result.outcome == outcomePanic)
	if result.outcome == outcomePanic {
		slog.LogAttrs(ctx, slog.LevelError, "river job panic",
			slog.Int64("job_id", job.ID),
			slog.String("queue", job.Queue),
			slog.String("kind", job.Kind),
			slog.Int("attempt", job.Attempt),
			slog.Int("max_attempts", job.MaxAttempts),
			slog.Bool("exhausted", exhausted),
		)
	}
	span.SetAttributes(
		attribute.String("job.outcome", string(result.outcome)),
		attribute.String("job.reason", result.reason),
		attribute.Bool("job.exhausted", exhausted),
	)
	if result.failed {
		span.SetStatus(otelcodes.Error, result.reason)
	}
	span.End()
	jobtelemetry.RecordAttempt(ctx, job, jobtelemetry.Attempt{
		Start:     start,
		Elapsed:   time.Since(start),
		Outcome:   string(result.outcome),
		Reason:    result.reason,
		Exhausted: exhausted,
	})
}

func startJobSpan(ctx context.Context, job *rivertype.JobRow, parent, opRef string) (context.Context, trace.Span) {
	attrs := []attribute.KeyValue{
		attribute.Int64("job.id", job.ID),
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.Int("job.attempt", job.Attempt),
		attribute.Int("job.max_attempts", job.MaxAttempts),
	}
	if opRef != "" {
		attrs = append(attrs, attribute.String("operation.ref", opRef))
	}
	delayed := !job.CreatedAt.IsZero() && job.ScheduledAt.After(job.CreatedAt.Add(time.Second))
	return correlation.StartAttempt(ctx, correlation.Attempt{
		Scope:      jobtelemetry.ScopeName,
		Name:       "river.attempt",
		Parent:     parent,
		LinkParent: job.Attempt > 1 || delayed,
	}, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...))
}

func safeReason(err error) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return errCommitUnknown
	}
	if re, ok := errors.AsType[ReasonError](err); ok && !isNilValue(re) {
		if code := re.JobReason(); reasonPattern.MatchString(code) {
			return safeTokenError(code)
		}
	}
	if errors.Is(err, postgres.ErrTarget) {
		return errTargetRejected
	}
	return nil
}

type joinedError interface {
	error
	Unwrap() []error
}

func isControlSignal(err, target error) bool {
	if joined, ok := errors.AsType[joinedError](err); ok {
		causes := joined.Unwrap()
		return len(causes) == 1 && isControlSignal(causes[0], target)
	}
	for ; err != nil; err = errors.Unwrap(err) {
		if err == target { //nolint:errorlint // River matches all JobCancel errors with Is. Only accept the exact signal on a single chain.
			return true
		}
	}
	return false
}

func isRemotelyCancelled(ctx context.Context) bool {
	return isControlSignal(context.Cause(ctx), rivertype.ErrJobCancelledRemotely)
}

func remoteStop(err error) bool {
	if cancel, ok := errors.AsType[*river.JobCancelError](err); ok {
		return isControlSignal(cancel, rivertype.ErrJobCancelledRemotely)
	}
	return errors.Is(err, context.Canceled)
}

func classifyFailure(ctx context.Context, err error) attemptResult {
	remote := isRemotelyCancelled(ctx)
	snooze, _ := errors.AsType[*river.JobSnoozeError](err)
	validSnooze := snooze != nil && snooze.Duration >= 0 && isControlSignal(err, snooze)
	if !remote && validSnooze {
		return attemptResult{outcome: outcomeSnoozed, reason: "job_snoozed", err: river.JobSnooze(snooze.Duration)}
	}
	cancel, _ := errors.AsType[*river.JobCancelError](err)
	reason := safeReason(err)
	if reason == nil {
		switch {
		case remote && (ctxerr.All(err, remoteStop) || validSnooze):
			return cancelledAttempt(errRemoteCancel)
		case cancel == nil && ctxerr.Canceled(ctx, err):
			return attemptResult{outcome: outcomeInterrupted, reason: context.Canceled.Error(), err: context.Canceled}
		default:
			reason = failureReason(ctx, err)
		}
	}
	if remote || cancel != nil {
		return cancelledAttempt(reason)
	}
	return attemptWithError(outcomeFailed, reason)
}

func isDatabaseError(err error) bool {
	_, server := errors.AsType[*pgconn.PgError](err)
	_, connect := errors.AsType[*pgconn.ConnectError](err)
	return server || connect ||
		errors.Is(err, pgconn.ErrConnClosed) ||
		errors.Is(err, postgres.ErrAcquireTimeout) ||
		postgres.IsConnectionTimeout(err)
}

func failureReason(ctx context.Context, err error) error {
	if !isDatabaseError(err) {
		return errFailed
	}
	switch kind, _ := postgres.Classify(context.WithoutCancel(ctx), err); kind {
	case postgres.Unavailable:
		return errDBUnavailable
	case postgres.Timeout:
		return errDBTimeout
	default:
		return errFailed
	}
}

func attemptWithError(outcome attemptOutcome, err error) attemptResult {
	return attemptResult{outcome: outcome, reason: err.Error(), err: err, failed: true}
}

func cancelledAttempt(err error) attemptResult {
	return attemptResult{outcome: outcomeCancelled, reason: err.Error(), err: river.JobCancel(err), failed: !errors.Is(err, errRemoteCancel)}
}
