package schema_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

func TestIntakeStartup(t *testing.T) {
	if err := schema.CheckAccess(t.Context(), nil); !errors.Is(err, enqueue.ErrAccess) {
		t.Errorf("missing database = %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := schema.CheckAccess(ctx, &pgxpool.Pool{}); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled startup = %v", err)
	}
}
