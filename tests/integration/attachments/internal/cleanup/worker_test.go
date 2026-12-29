package cleanup_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/filecleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/tests/integration/attachments/internal/cleanup"
)

func TestHistoryRequired(t *testing.T) {
	for _, deleteObjects := range []bool{false, true} {
		if w, err := cleanup.Open(nil, filecleanup.Config{DeleteObjects: deleteObjects}); w != nil || !errors.Is(err, jobs.ErrConfig) || jobs.StartupReason(err) != "configuration_invalid component=worker field=HistoryVerified reason=required" {
			t.Fatalf("unverified history accepted or checked too late: %v", err)
		}
	}
	if _, err := cleanup.Open(nil, filecleanup.Config{HistoryVerified: true}); err != nil {
		t.Fatalf("preview required storage: %v", err)
	}
}
