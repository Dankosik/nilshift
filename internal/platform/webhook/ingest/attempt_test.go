package ingest_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/webhook/ingest"
)

func TestAttemptRequiresLoad(t *testing.T) {
	var attempt ingest.Attempt
	err := attempt.Run(func(pgx.Tx) (ingest.Decision, error) {
		t.Fatal("effect applied before loading an attempt")
		return ingest.Decision{}, nil
	})
	if !errors.Is(err, ingest.ErrAttempt) {
		t.Fatalf("unloaded attempt = %v", err)
	}
}

func TestLoadForAttemptRequiresRunningAttempt(t *testing.T) {
	for _, job := range []*river.Job[ingest.Args]{nil, {}, {JobRow: &rivertype.JobRow{State: rivertype.JobStateRunning}}} {
		if _, err := ingest.LoadForAttempt(t.Context(), nil, job); !errors.Is(err, ingest.ErrAttempt) {
			t.Fatalf("LoadForAttempt without attempt = %v", err)
		}
	}
}
