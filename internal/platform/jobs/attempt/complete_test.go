package attempt_test

import (
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/attempt"
)

func TestCompletionRequiresWorkerContext(t *testing.T) {
	started := time.Now()
	job := &river.Job[river.JobArgs]{JobRow: &rivertype.JobRow{ID: 1, Attempt: 1, AttemptedAt: &started, State: rivertype.JobStateRunning}}
	if err := attempt.CompleteTx(t.Context(), nil, job); !errors.Is(err, attempt.ErrInactive) {
		t.Fatalf("completion outside a worker returned %v", err)
	}
}
