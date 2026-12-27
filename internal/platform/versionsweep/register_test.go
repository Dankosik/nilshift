package versionsweep_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"testing"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/versionsweep"
)

func TestOpenReportsRequestBudgetConflict(t *testing.T) {
	cfg := versionsweep.Config{S3: s3store.Config{RequestTimeoutMillis: 3000}}
	for _, deleting := range []bool{false, true} {
		cfg.DeleteVersions = deleting
		if _, err := versionsweep.Prepare(nil, cfg); !errors.Is(err, jobs.ErrConfig) ||
			jobs.StartupReason(err) != "configuration_invalid component=worker field=HistoryVerified reason=required" {
			t.Fatal("an unverified history must prevent both expiry and deletion")
		}
	}
	cfg.HistoryVerified = true
	for _, ms := range []int64{3000, math.MaxInt64} {
		cfg.S3.RequestTimeoutMillis = ms
		_, err := versionsweep.Prepare(nil, cfg)
		if !errors.Is(err, jobs.ErrConfig) || jobs.StartupReason(err) != "configuration_invalid component=worker field=S3.RequestTimeoutMillis reason=conflict" {
			t.Fatalf("unexpected startup diagnostic: %s", jobs.StartupReason(err))
		}
	}
	cfg.S3.RequestTimeoutMillis = 2999
	_, err := versionsweep.Prepare(nil, cfg)
	if !errors.Is(err, s3store.ErrConfig) || jobs.StartupReason(err) != "configuration_invalid component=s3store field=Endpoint reason=invalid" {
		t.Fatalf("configuration within the budget did not reach S3 validation: %s", jobs.StartupReason(err))
	}
}

func TestCandidateVersionRedactsDiagnostics(t *testing.T) {
	candidate := s3store.Version{Key: "attachments/private-key-canary", VersionID: "private-version-canary"}
	if fmt.Sprintf("%+v", candidate) != "[redacted]" || fmt.Sprintf("%#v", candidate) != "s3store.Version{[redacted]}" {
		t.Fatal("candidate formatting did not redact object identifiers")
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	logger.InfoContext(t.Context(), "scan candidate", "candidate", candidate)
	line := logs.String()
	if !strings.Contains(line, `"candidate":"[redacted]"`) ||
		strings.Contains(line, candidate.Key) || strings.Contains(line, candidate.VersionID) {
		t.Fatal("candidate log did not redact object identifiers")
	}
}
