package telemetry_test

import (
	"encoding/json/v2"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	jobtelemetry "example.com/backend/internal/platform/jobs/internal/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRecordAttemptMetricsLogsAndProviderIsolation(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	logs := oteltest.CaptureLogs(t)

	scheduled := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	jobtelemetry.RecordAttempt(t.Context(), &rivertype.JobRow{
		ID: 42, Queue: "mail", Kind: "send_v1", Attempt: 2, MaxAttempts: 5, ScheduledAt: scheduled,
	}, jobtelemetry.Attempt{
		Start: scheduled.Add(250 * time.Millisecond), Elapsed: 50 * time.Millisecond,
		Outcome: "retryable", Reason: "timeout",
	})
	jobtelemetry.RecordAttempt(t.Context(), &rivertype.JobRow{
		ID: 43, Queue: "mail", Kind: "send_v1", Attempt: 5, MaxAttempts: 5, ScheduledAt: scheduled.Add(time.Second),
	}, jobtelemetry.Attempt{
		Start: scheduled, Elapsed: 10 * time.Millisecond,
		Outcome: "discarded", Reason: "bad_input", Exhausted: true,
	})

	collected := oteltest.CollectMetrics(t, reader)
	attempts := oteltest.IntSumPoints(t, collected, "jobs_attempts_total")
	if len(attempts) != 2 {
		t.Fatalf("attempts data points = %d, want 2", len(attempts))
	}
	for _, dp := range attempts {
		queue, _ := dp.Attributes.Value("job.queue")
		kind, _ := dp.Attributes.Value("job.kind")
		outcome, _ := dp.Attributes.Value("job.outcome")
		exhausted, ok := dp.Attributes.Value("job.exhausted")
		wantExhausted := outcome.AsString() == "discarded"
		if dp.Value != 1 || queue.AsString() != "mail" || kind.AsString() != "send_v1" ||
			!ok || exhausted.Type() != attribute.BOOL || exhausted.AsBool() != wantExhausted {
			t.Fatalf("unexpected attempt point %+v", dp)
		}
	}

	durations := oteltest.HistogramPoints(t, collected, "jobs_attempt_duration_seconds")
	if len(durations) != 2 {
		t.Fatalf("duration data points = %d, want 2", len(durations))
	}
	for _, dp := range durations {
		if _, hasExhausted := dp.Attributes.Value("job.exhausted"); hasExhausted {
			t.Fatal("duration histogram must not carry job.exhausted")
		}
		outcome, _ := dp.Attributes.Value("job.outcome")
		wantSum := 0.05
		if outcome.AsString() == "discarded" {
			wantSum = 0.01
		}
		if dp.Count != 1 || dp.Sum != wantSum {
			t.Fatalf("outcome=%q duration count=%d sum=%v, want 1/%v", outcome.AsString(), dp.Count, dp.Sum, wantSum)
		}
	}

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("log lines = %d, want 2:\n%s", len(lines), logs.String())
	}
	var first, second map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatal(err)
	}
	if first["msg"] != "river attempt" || first["overdue_ms"] != float64(250) || first["reason"] != "timeout" {
		t.Fatalf("unexpected first log entry: %v", first)
	}
	if second["overdue_ms"] != float64(0) || second["exhausted"] != true || second["outcome"] != "discarded" {
		t.Fatalf("unexpected second log entry: %v", second)
	}

	nextReader := oteltest.RecordMetrics(t)
	jobtelemetry.RecordAttempt(t.Context(), &rivertype.JobRow{
		ID: 1, Queue: "mail", Kind: "send_v1", Attempt: 1, MaxAttempts: 3, ScheduledAt: scheduled,
	}, jobtelemetry.Attempt{Start: scheduled, Elapsed: 15 * time.Millisecond, Outcome: "success"})
	nextPoints := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, nextReader), "jobs_attempts_total")
	if len(nextPoints) != 1 || nextPoints[0].Value != 1 {
		t.Fatalf("isolated provider points = %+v, want single point", nextPoints)
	}
}

type failingMeterProvider struct {
	noop.MeterProvider
}

func (failingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return failingMeter{}
}

type failingMeter struct {
	noop.Meter
}

func (failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return nil, errors.New("counter unavailable")
}

func (failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errors.New("histogram unavailable")
}

func TestRecordAttemptToleratesMeterInstrumentErrors(t *testing.T) {
	oteltest.IsolateGlobals(t)
	otel.SetMeterProvider(failingMeterProvider{})
	logs := oteltest.CaptureLogs(t)

	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	jobtelemetry.RecordAttempt(t.Context(), &rivertype.JobRow{
		ID: 7, Queue: "mail", Kind: "send_v1", Attempt: 1, MaxAttempts: 3, ScheduledAt: now,
	}, jobtelemetry.Attempt{Start: now, Elapsed: time.Millisecond, Outcome: "success"})

	if !strings.Contains(logs.String(), `"msg":"river attempt"`) {
		t.Fatalf("missing attempt log after meter failure: %s", logs.String())
	}
}
