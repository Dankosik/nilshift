package idempotency

import (
	"strings"
	"sync"
	"testing"

	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRecordOutcomeValidationAndMeterProviderIsolation(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	for _, badOp := range []string{"", "/v1/invitations", "BadOp", "op with space", "1leading", "trailing.", "a..b", "a-_b", "a@b.test", "orders\n", strings.Repeat("a", 65)} {
		RecordOutcome(t.Context(), badOp, OutcomeCreated)
	}
	for _, badOutcome := range []Outcome{"", "invalid", "secret-canary", "timeout", "unavailable"} {
		RecordOutcome(t.Context(), "invitations.create", badOutcome)
	}

	valid := []struct {
		operation string
		outcome   Outcome
	}{
		{"invitations.create", OutcomeCreated},
		{"payment.start", OutcomeReplayed},
		{"cancel_draft", OutcomeReplayedRace},
		{"booking.reserve", OutcomeMismatch},
		{"invitations.create", OutcomeDenied},
		{"cancel_draft", OutcomeUnknown},
		{"create_draft", OutcomeInProgress},
		{"booking.reserve", OutcomeAborted},
		{"az09" + strings.Repeat("x", 60), OutcomeCreated},
		{"a", OutcomeCreated},
		{"orders.v2_cancel-3", OutcomeCreated},
	}
	var wg sync.WaitGroup
	for _, tc := range valid {
		wg.Go(func() {
			RecordOutcome(t.Context(), tc.operation, tc.outcome)
		})
	}
	wg.Wait()

	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
	if len(points) != len(valid) {
		t.Fatalf("idempotency_outcomes_total points = %d, want %d", len(points), len(valid))
	}
	nextReader := oteltest.RecordMetrics(t)
	RecordOutcome(t.Context(), "zone.create", OutcomeCreated)
	nextPoints := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, nextReader), "idempotency_outcomes_total")
	if len(nextPoints) != 1 || nextPoints[0].Value != 1 {
		t.Fatalf("isolated provider points = %+v, want single point", nextPoints)
	}
}
