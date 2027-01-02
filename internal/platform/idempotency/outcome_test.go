package idempotency_test

import (
	"strings"
	"sync"
	"testing"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestOutcomeClassification(t *testing.T) {
	for _, tc := range []struct {
		outcome idempotency.Outcome
		replay  bool
		success bool
	}{
		{idempotency.OutcomeCreated, false, true},
		{idempotency.OutcomeReplayed, true, true},
		{idempotency.OutcomeReplayedRace, true, true},
		{idempotency.OutcomeMismatch, false, false},
		{idempotency.OutcomeDenied, false, false},
		{idempotency.OutcomeUnknown, false, false},
		{idempotency.OutcomeInProgress, false, false},
		{idempotency.OutcomeAborted, false, false},
		{"", false, false},
		{"other", false, false},
	} {
		if got := tc.outcome.IsReplay(); got != tc.replay {
			t.Errorf("%q.IsReplay() = %t, want %t", tc.outcome, got, tc.replay)
		}
		if got := tc.outcome.IsSuccess(); got != tc.success {
			t.Errorf("%q.IsSuccess() = %t, want %t", tc.outcome, got, tc.success)
		}
	}
}

func TestRecordOutcomeValidationAndMeterProviderIsolation(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	for _, badOp := range []string{"", "/v1/invitations", "BadOp", "op with space", "1leading", "trailing.", "a..b", "a-_b", "a@b.test", "orders\n", strings.Repeat("a", 65)} {
		idempotency.RecordOutcome(t.Context(), badOp, idempotency.OutcomeCreated)
	}
	for _, badOutcome := range []idempotency.Outcome{"", "invalid", "secret-canary", "timeout", "unavailable"} {
		idempotency.RecordOutcome(t.Context(), "invitations.create", badOutcome)
	}

	valid := []struct {
		operation string
		outcome   idempotency.Outcome
	}{
		{"invitations.create", idempotency.OutcomeCreated},
		{"payment.start", idempotency.OutcomeReplayed},
		{"cancel_draft", idempotency.OutcomeReplayedRace},
		{"booking.reserve", idempotency.OutcomeMismatch},
		{"invitations.create", idempotency.OutcomeDenied},
		{"cancel_draft", idempotency.OutcomeUnknown},
		{"create_draft", idempotency.OutcomeInProgress},
		{"booking.reserve", idempotency.OutcomeAborted},
		{"az09" + strings.Repeat("x", 60), idempotency.OutcomeCreated},
		{"a", idempotency.OutcomeCreated},
		{"orders.v2_cancel-3", idempotency.OutcomeCreated},
	}
	var wg sync.WaitGroup
	for _, tc := range valid {
		wg.Go(func() {
			idempotency.RecordOutcome(t.Context(), tc.operation, tc.outcome)
		})
	}
	wg.Wait()

	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
	if len(points) != len(valid) {
		t.Fatalf("idempotency_outcomes_total points = %d, want %d", len(points), len(valid))
	}
	nextReader := oteltest.RecordMetrics(t)
	idempotency.RecordOutcome(t.Context(), "zone.create", idempotency.OutcomeCreated)
	nextPoints := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, nextReader), "idempotency_outcomes_total")
	if len(nextPoints) != 1 || nextPoints[0].Value != 1 {
		t.Fatalf("isolated provider points = %+v, want single point", nextPoints)
	}
}
