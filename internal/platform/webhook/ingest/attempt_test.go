package ingest_test

import (
	"errors"
	"testing"
	"time"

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
	if ingest.Completed("", "ref") != (ingest.Decision{}) ||
		ingest.Blocked("", "ref") != (ingest.Decision{}) ||
		ingest.RetryAfterCommit(nil) != (ingest.Decision{}) {
		t.Fatal("empty decision constructor produced non-zero Decision")
	}
	if ingest.Completed("applied", "") == (ingest.Decision{}) ||
		ingest.Blocked("conflict", "") == (ingest.Decision{}) ||
		ingest.RetryAfterCommit(ingest.ErrAttempt) == (ingest.Decision{}) {
		t.Fatal("valid decision constructor produced zero Decision")
	}
}

func TestLoadForAttemptRequiresRunningAttempt(t *testing.T) {
	for _, job := range []*river.Job[ingest.Args]{nil, {}, {JobRow: &rivertype.JobRow{State: rivertype.JobStateRunning}}} {
		if _, err := ingest.LoadForAttempt(t.Context(), nil, job); !errors.Is(err, ingest.ErrAttempt) {
			t.Fatalf("LoadForAttempt without attempt = %v", err)
		}
	}
	started := time.Now()
	active := &river.Job[ingest.Args]{JobRow: &rivertype.JobRow{
		ID: 1, Kind: ingest.Kind, Attempt: 1, AttemptedAt: &started, State: rivertype.JobStateRunning,
	}}
	if _, err := ingest.LoadForAttempt(t.Context(), nil, active); err == nil || errors.Is(err, ingest.ErrAttempt) {
		t.Fatalf("LoadForAttempt outside worker context = %v, want river metadata error", err)
	}
}
