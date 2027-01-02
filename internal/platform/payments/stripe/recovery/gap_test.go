package recovery_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/payments/stripe/recovery"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestGapAuthorityBeforeLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	id := uuid.NewV7().String()
	gap := ingest.Gap{SourceID: "stripe:test:acct_rent:payments", Start: time.Unix(1, 0), End: time.Unix(2, 0)}
	if _, err := recovery.Enqueue(ctx, nil, "acct_rent", gap, id); !errors.Is(err, ingest.ErrRestore) {
		t.Fatalf("missing history: %v", err)
	}
	gap.HistoryVerified = true
	if _, err := recovery.Enqueue(ctx, nil, "acct_rent", gap, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected matching source: %v", err)
	}
	if _, err := recovery.Enqueue(ctx, nil, "acct_other", gap, id); err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("accepted foreign source: %v", err)
	}
}
