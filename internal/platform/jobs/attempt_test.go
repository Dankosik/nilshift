package jobs

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type testReasonError string

func (e testReasonError) Error() string     { return string(e) }
func (e testReasonError) JobReason() string { return string(e) }

type unconfirmedError struct{ error }

func (e unconfirmedError) Unwrap() error   { return e.error }
func (unconfirmedError) JobReason() string { return "publication_unconfirmed" }

func TestAttemptMiddlewareOutcomesAndRedaction(t *testing.T) {
	const secret = "SECRET_JOB_CANARY_9911"
	mw := river.WorkerMiddlewareFunc(observeAttempt)
	job := &rivertype.JobRow{
		ID:          42,
		Queue:       "mail",
		Kind:        "mail_send_v1",
		Attempt:     1,
		MaxAttempts: 3,
		ScheduledAt: time.Now(),
	}

	t.Run("invalid_operation_ref_preserves_caller", func(t *testing.T) {
		const ref = "0123456789abcdef"
		ctx := correlation.WithOperationRef(t.Context(), ref)
		logs := oteltest.CaptureLogs(t)
		row := *job
		row.Metadata = []byte(`{"op_ref":"private-marker-1"}`)
		err := mw.Work(ctx, &row, func(work context.Context) error {
			if correlation.OperationRef(work) != ref {
				t.Fatal("invalid job metadata replaced caller reference")
			}
			return nil
		})
		if err != nil || strings.Contains(logs.String(), "private-marker-1") || !strings.Contains(logs.String(), ref) {
			t.Fatalf("unexpected operation reference in attempt log: %v", err)
		}
	})

	t.Run("success", func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		reader := oteltest.RecordMetrics(t)
		spans := oteltest.RecordSpans(t)

		if err := mw.Work(t.Context(), job, func(context.Context) error { return nil }); err != nil {
			t.Fatalf("Work returned %v", err)
		}
		if !strings.Contains(logs.String(), `"outcome":"success"`) {
			t.Fatalf("missing success attempt log: %s", logs.String())
		}
		if !strings.Contains(logs.String(), `"reason":""`) {
			t.Fatalf("success reason is not empty: %s", logs.String())
		}
		if len(spans.Ended()) != 1 {
			t.Fatalf("ended spans = %d, want 1", len(spans.Ended()))
		}
		if got := spans.Ended()[0].Status(); got.Code != otelcodes.Unset || got.Description != "" {
			t.Errorf("success status = %+v, want unset", got)
		}
		metrics := oteltest.CollectMetrics(t, reader)
		_, hasAttempts := metrics["jobs_attempts_total"]
		_, hasDuration := metrics["jobs_attempt_duration_seconds"]
		if !hasAttempts || !hasDuration {
			t.Fatalf("missing job metrics: attempts=%t duration=%t", hasAttempts, hasDuration)
		}
	})

	for _, tc := range []struct {
		attempt   int
		exhausted bool
	}{{1, false}, {3, true}} {
		t.Run(fmt.Sprintf("panic_recovered_and_redacted/attempt_%d", tc.attempt), func(t *testing.T) {
			logs := oteltest.CaptureLogs(t)
			oteltest.RecordMetrics(t)
			spans := oteltest.RecordSpans(t)

			row := *job
			row.Attempt = tc.attempt
			err := mw.Work(t.Context(), &row, func(context.Context) error {
				panic("boom " + secret)
			})
			if err == nil || err.Error() != "job_panic" {
				t.Fatalf("panic returned %v, want job_panic", err)
			}
			if strings.Contains(logs.String(), secret) {
				t.Fatalf("panic secret leaked in logs: %s", logs.String())
			}
			var gotPanic, gotAttempt bool
			for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatal(err)
				}
				switch entry["msg"] {
				case "river job panic":
					gotPanic = entry["level"] == "ERROR" && entry["attempt"] == float64(tc.attempt) &&
						entry["max_attempts"] == float64(3) && entry["exhausted"] == tc.exhausted
				case "river attempt":
					gotAttempt = entry["outcome"] == "panic" && entry["exhausted"] == tc.exhausted
				}
			}
			if !gotPanic || !gotAttempt {
				t.Fatalf("incorrect panic or attempt log: %s", logs.String())
			}
			if len(spans.Ended()) != 1 || spans.Ended()[0].Status().Description != "job_panic" {
				t.Fatalf("unexpected panic span: %+v", spans.Ended())
			}
		})
	}

	t.Run("snooze_and_cancel_passthrough_with_redaction", func(t *testing.T) {
		oteltest.CaptureLogs(t)
		oteltest.RecordMetrics(t)
		spans := oteltest.RecordSpans(t)

		for _, duration := range []time.Duration{30 * time.Second, 0} {
			row := *job
			row.Attempt = row.MaxAttempts
			snoozeErr := mw.Work(t.Context(), &row, func(context.Context) error {
				return river.JobSnooze(duration)
			})
			snoozed, ok := errors.AsType[*river.JobSnoozeError](snoozeErr)
			if !ok || snoozed.Duration != duration {
				t.Fatalf("snooze returned %v, want %s JobSnoozeError", snoozeErr, duration)
			}
		}

		cancelReasonErr := mw.Work(t.Context(), job, func(context.Context) error {
			return river.JobCancel(testReasonError("mail_permanent"))
		})
		cancelled, ok := errors.AsType[*river.JobCancelError](cancelReasonErr)
		if !ok || cancelled.Unwrap().Error() != "mail_permanent" {
			t.Fatalf("cancel with ReasonError returned %v", cancelReasonErr)
		}

		cancelSecretErr := mw.Work(t.Context(), job, func(context.Context) error {
			return river.JobCancel(errors.New("bad " + secret))
		})
		cancelledSecret, ok := errors.AsType[*river.JobCancelError](cancelSecretErr)
		if !ok || cancelledSecret.Unwrap().Error() != "job_failed" || strings.Contains(cancelSecretErr.Error(), secret) {
			t.Fatalf("cancel secret leaked: %v", cancelSecretErr)
		}
		ended := spans.Ended()
		if len(ended) != 4 {
			t.Fatalf("ended spans = %d, want 4", len(ended))
		}
		for _, span := range ended[:2] {
			if got := span.Status(); got.Code != otelcodes.Unset || got.Description != "" {
				t.Errorf("snooze status = %+v, want unset", got)
			}
			attrs := attribute.NewSet(span.Attributes()...)
			outcome, _ := attrs.Value("job.outcome")
			reason, _ := attrs.Value("job.reason")
			exhausted, _ := attrs.Value("job.exhausted")
			if outcome.AsString() != "snoozed" || reason.AsString() != "job_snoozed" || exhausted != attribute.BoolValue(false) {
				t.Errorf("unexpected snooze attributes: %v", attrs)
			}
		}
		for i, want := range []string{"mail_permanent", "job_failed"} {
			if got := ended[i+2].Status(); got.Code != otelcodes.Error || got.Description != want {
				t.Errorf("cancel status = %+v, want error %q", got, want)
			}
		}
	})

	t.Run("last_attempt_commit_unknown", func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		oteltest.RecordMetrics(t)
		spans := oteltest.RecordSpans(t)
		row := *job
		row.Attempt = row.MaxAttempts
		err := mw.Work(t.Context(), &row, func(context.Context) error { return postgres.ErrCommitUnknown })
		if err == nil || err.Error() != "job_commit_unknown" || !strings.Contains(logs.String(), `"exhausted":true`) {
			t.Fatalf("unknown commit on last attempt: %v, %s", err, logs.String())
		}
		attrs := attribute.NewSet(spans.Ended()[0].Attributes()...)
		if got, _ := attrs.Value("job.exhausted"); got != attribute.BoolValue(true) {
			t.Fatalf("exhausted = %v", got)
		}
	})

	t.Run("error_classification", func(t *testing.T) {
		oteltest.CaptureLogs(t)
		oteltest.RecordMetrics(t)

		canceled, stop := context.WithCancel(t.Context())
		stop()
		remoteCtx, remoteStop := context.WithCancelCause(t.Context())
		remoteStop(rivertype.ErrJobCancelledRemotely)

		for _, tc := range []struct {
			name        string
			ctx         context.Context
			in          error
			wantText    string
			wantOutcome string
			wantStatus  otelcodes.Code
		}{
			{"reason_error_wrapped", t.Context(), fmt.Errorf("wrap %s: %w", secret, testReasonError("mail_rate_limited")), "mail_rate_limited", "failed", otelcodes.Error},
			{"invalid_reason_token", t.Context(), testReasonError("BAD TOKEN " + secret), "job_failed", "failed", otelcodes.Error},
			{"commit_unknown", t.Context(), fmt.Errorf("%s: %w", secret, postgres.ErrCommitUnknown), "job_commit_unknown", "failed", otelcodes.Error},
			{"pg_target", t.Context(), postgres.ErrTarget, "job_target_rejected", "failed", otelcodes.Error},
			{"pg_timeout", t.Context(), &pgconn.PgError{Code: pgerrcode.QueryCanceled}, "job_db_timeout", "failed", otelcodes.Error},
			{"pg_unavailable", t.Context(), &pgconn.PgError{Code: pgerrcode.TooManyConnections}, "job_db_unavailable", "failed", otelcodes.Error},
			{"raw_secret", t.Context(), errors.New("raw " + secret), "job_failed", "failed", otelcodes.Error},
			{"context_canceled", canceled, fmt.Errorf("wait: %w", context.Canceled), "context canceled", "interrupted", otelcodes.Unset},
			{"joined_stop", canceled, fmt.Errorf("workers: %w", errors.Join(canceled.Err(), canceled.Err())), "context canceled", "interrupted", otelcodes.Unset},
			{"joined_snooze", t.Context(), errors.Join(river.JobSnooze(time.Minute), nil), "job_snoozed", "snoozed", otelcodes.Unset},
			{"snooze_commit_unknown", t.Context(), errors.Join(river.JobSnooze(time.Minute), postgres.ErrCommitUnknown), "job_commit_unknown", "failed", otelcodes.Error},
			{"snooze_cleanup_failure", t.Context(), errors.Join(river.JobSnooze(time.Minute), errors.New(secret)), "job_failed", "failed", otelcodes.Error},
			{"work_budget", t.Context(), context.DeadlineExceeded, "job_failed", "failed", otelcodes.Error},
			{"non_database_eof", t.Context(), io.EOF, "job_failed", "failed", otelcodes.Error},
			{"aborted_before_commit", canceled, postgres.Commit(canceled, nil), "context canceled", "interrupted", otelcodes.Unset},
			{"remote_before_commit", remoteCtx, postgres.Commit(remoteCtx, nil), "job_cancelled_remotely", "cancelled", otelcodes.Unset},
			{"aborted_with_cleanup_failure", canceled, errors.Join(postgres.Commit(canceled, nil), errors.New(secret)), "job_failed", "failed", otelcodes.Error},
			{"remote_abort_with_cleanup_failure", remoteCtx, errors.Join(postgres.Commit(remoteCtx, nil), errors.New(secret)), "job_failed", "cancelled", otelcodes.Error},
			{"lost_commit_reply", canceled, errors.Join(postgres.ErrCommitUnknown, context.Canceled), "job_commit_unknown", "failed", otelcodes.Error},
			{"dependency_canceled", t.Context(), context.Canceled, "job_failed", "failed", otelcodes.Error},
			{"interrupted_publish", canceled, testReasonError("publication_unconfirmed"), "publication_unconfirmed", "failed", otelcodes.Error},
			{"remote_cancel_context", remoteCtx, fmt.Errorf("wait: %w", remoteCtx.Err()), "job_cancelled_remotely", "cancelled", otelcodes.Unset},
			{"parallel_remote_stop", remoteCtx, errors.Join(remoteCtx.Err(), context.Cause(remoteCtx)), "job_cancelled_remotely", "cancelled", otelcodes.Unset},
			{"remote_stop_with_job_cancel", remoteCtx, errors.Join(context.Cause(remoteCtx), river.JobCancel(errors.New(secret))), "job_failed", "cancelled", otelcodes.Error},
			{"remote_cancel_wrapped_cause", remoteCtx, fmt.Errorf("wait: %w", context.Cause(remoteCtx)), "job_cancelled_remotely", "cancelled", otelcodes.Unset},
			{"remote_cancel_with_commit_loss", remoteCtx, errors.Join(context.Cause(remoteCtx), postgres.ErrCommitUnknown), "job_commit_unknown", "cancelled", otelcodes.Error},
			{"remote_cancel_with_other_failure", remoteCtx, errors.Join(context.Canceled, errors.New(secret)), "job_failed", "cancelled", otelcodes.Error},
			{"remote_cancel_snooze", remoteCtx, river.JobSnooze(time.Second), "job_cancelled_remotely", "cancelled", otelcodes.Unset},
			{"remote_cancel_snooze_with_cleanup_failure", remoteCtx, errors.Join(river.JobSnooze(time.Second), errors.New(secret)), "job_failed", "cancelled", otelcodes.Error},
			{"remote_cancel_reason", remoteCtx, testReasonError("mail_retryable"), "mail_retryable", "cancelled", otelcodes.Error},
			{"remote_cancel_unconfirmed", remoteCtx, unconfirmedError{context.Canceled}, "publication_unconfirmed", "cancelled", otelcodes.Error},
			{"remote_cancel_db_timeout", remoteCtx, &pgconn.PgError{Code: pgerrcode.QueryCanceled}, "job_db_timeout", "cancelled", otelcodes.Error},
			{"remote_cancel_permanent", remoteCtx, river.JobCancel(testReasonError("mail_permanent")), "mail_permanent", "cancelled", otelcodes.Error},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spans := oteltest.RecordSpans(t)
				got := mw.Work(tc.ctx, job, func(context.Context) error { return tc.in })
				if len(spans.Ended()) != 1 {
					t.Fatalf("ended spans = %d, want 1", len(spans.Ended()))
				}
				span := spans.Ended()[0]
				attrs := attribute.NewSet(span.Attributes()...)
				outcome, _ := attrs.Value("job.outcome")
				reason, _ := attrs.Value("job.reason")
				if outcome.AsString() != tc.wantOutcome || reason.AsString() != tc.wantText {
					t.Errorf("outcome and reason = %s/%s, want %s/%s", outcome.AsString(), reason.AsString(), tc.wantOutcome, tc.wantText)
				}
				var description string
				if tc.wantStatus == otelcodes.Error {
					description = tc.wantText
				}
				if status := span.Status(); status.Code != tc.wantStatus || status.Description != description {
					t.Errorf("span status = %+v, want %s %q", status, tc.wantStatus, description)
				}
				if tc.wantOutcome == "interrupted" && !errors.Is(got, context.Canceled) {
					t.Fatalf("interrupted work returned %v, want context.Canceled", got)
				}
				if strings.Contains(got.Error(), secret) {
					t.Fatalf("secret leaked in error %q", got.Error())
				}
				if tc.wantOutcome == "snoozed" {
					if s, ok := errors.AsType[*river.JobSnoozeError](got); !ok || s.Duration != time.Minute {
						t.Fatalf("snooze with successful cleanup returned %v", got)
					}
					return
				}
				if tc.wantOutcome == "cancelled" {
					c, ok := errors.AsType[*river.JobCancelError](got)
					if !ok || c.Unwrap().Error() != tc.wantText {
						t.Fatalf("got %v, want JobCancel(%q)", got, tc.wantText)
					}
					return
				}
				if got.Error() != tc.wantText {
					t.Fatalf("got %q, want %q", got.Error(), tc.wantText)
				}
			})
		}
	})

	t.Run("guard_attempt_requires_attempted_at", func(t *testing.T) {
		for _, row := range []*rivertype.JobRow{nil, {ID: 1, Attempt: 1}} {
			if err := guardAttempt(t.Context(), row, func(context.Context) error {
				t.Fatal("next entered without active AttemptedAt")
				return nil
			}); !errors.Is(err, ErrAttempt) {
				t.Fatalf("guardAttempt(%+v) = %v, want ErrAttempt", row, err)
			}
		}
	})
}
