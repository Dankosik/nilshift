package jobstest

import (
	"context"
	"time"

	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/internal/telemetry"
)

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
