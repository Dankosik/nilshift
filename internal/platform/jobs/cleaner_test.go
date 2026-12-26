package jobs

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/jobs/enqueue"
)

func TestRiverCleanupFollowsDefaultLogger(t *testing.T) {
	client, err := enqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}
	startup := captureLogs(t)
	handler := new(riverCleanerLogHandler)
	logger := slog.New(handler).With("error", "private_detail")
	handler.reportRetention(t.Context(), "orders", client, time.Hour)

	active := captureLogs(t)
	logger.InfoContext(t.Context(), "maintenance.JobCleaner: Ran successfully", slog.Int("num_jobs_deleted", 2))
	if !strings.Contains(startup.String(), "river retention") || strings.Contains(startup.String(), "river cleanup") {
		t.Fatal("startup logger must receive only the retention report")
	}
	logs := active.String()
	if !strings.Contains(logs, `"client_id":"`+client.ID()+`"`) || !strings.Contains(logs, `"deleted_count":2`) ||
		strings.Contains(logs, "private_detail") {
		t.Fatal("current logger did not receive the redacted cleanup result for this client")
	}
}
