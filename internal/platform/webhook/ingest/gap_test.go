package ingest_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/webhook/ingest"
)

func TestGapRequiresVerifiedHistory(t *testing.T) {
	start := time.Date(2026, 3, 9, 13, 0, 0, 0, time.UTC)
	g := ingest.Gap{SourceID: "shop", Start: start, End: start.Add(time.Hour)}
	err := g.Check(t.Context(), nil, "shop")
	if !errors.Is(err, ingest.ErrRestore) || !strings.Contains(err.Error(), "[2026-03-09T13:00:00Z, 2026-03-09T14:00:00Z)") {
		t.Fatalf("restore handoff missing affected interval: %v", err)
	}
	g.HistoryVerified = true
	if err := g.Check(t.Context(), nil, "other"); !errors.Is(err, ingest.ErrSourceMismatch) {
		t.Fatalf("accepted a different source: %v", err)
	}
	emptySource := g
	emptySource.SourceID = ""
	if err := emptySource.Check(t.Context(), nil, ""); !errors.Is(err, ingest.ErrSourceMismatch) {
		t.Fatalf("accepted empty source: %v", err)
	}
	if err := g.Check(t.Context(), nil, "shop"); err != nil {
		t.Fatalf("status-only inquiry rejected: %v", err)
	}
	withEvent := g
	withEvent.EventID = "evt_1"
	if err := withEvent.Check(t.Context(), nil, "shop"); !errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("missing pool with event ID = %v, want ErrConfig", err)
	}
	g.End = g.Start
	err = g.Check(t.Context(), nil, "shop")
	if !errors.Is(err, ingest.ErrRestore) || !strings.Contains(err.Error(), "invalid interval [2026-03-09T13:00:00Z, 2026-03-09T13:00:00Z)") {
		t.Fatalf("missing interval diagnostic: %v", err)
	}
	g.Start = time.Time{}
	if err := g.Check(t.Context(), nil, "shop"); !errors.Is(err, ingest.ErrRestore) || !strings.Contains(err.Error(), "invalid interval") {
		t.Fatalf("missing start diagnostic: %v", err)
	}
	g.HistoryVerified = false
	if err := g.Check(t.Context(), nil, "shop"); !errors.Is(err, ingest.ErrRestore) || strings.Contains(err.Error(), "invalid interval") {
		t.Fatalf("history must take priority over interval validation: %v", err)
	}
}
