// Package jobstest provides test helpers for exercising River job telemetry
// without running a database worker.
package jobstest

import (
	"context"
	"time"

	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/internal/telemetry"
)

// EmitAttemptMetrics records a synthetic successful job attempt on ctx for
// contract tests verifying OpenTelemetry job metric instrumentation.
func EmitAttemptMetrics(ctx context.Context) {
	now := time.Now()
	telemetry.RecordAttempt(ctx, &rivertype.JobRow{
		ID:          1,
		Queue:       "default",
		Kind:        "contract_v1",
		Attempt:     1,
		MaxAttempts: 1,
		ScheduledAt: now,
	}, telemetry.Attempt{Start: now, Elapsed: time.Millisecond, Outcome: "success"})
}
