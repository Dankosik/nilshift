package ingest_test

import (
	"errors"
	"testing"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/webhook/ingest"
)

func TestLoadRequiresRunningAttempt(t *testing.T) {
	for _, job := range []*river.Job[ingest.Args]{nil, {}, {JobRow: &rivertype.JobRow{State: rivertype.JobStateRunning}}} {
		if _, err := ingest.Load(t.Context(), nil, job); !errors.Is(err, ingest.ErrAttempt) {
			t.Fatalf("Load without attempt = %v", err)
		}
	}
}
