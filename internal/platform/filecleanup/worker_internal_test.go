package filecleanup

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestBoundWorkerRejectsNonPositiveLimit(t *testing.T) {
	w := &Worker{
		pool:   postgrestest.UnreachablePool(t),
		policy: Policy{PreviewSQL: "SELECT 0"},
	}
	for _, limit := range []int{0, -1} {
		if _, err := w.Run(t.Context(), limit); !errors.Is(err, jobs.ErrConfig) {
			t.Fatalf("Run(limit=%d) = %v, want ErrConfig", limit, err)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.Run(canceled, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(canceled, limit=1) = %v, want context.Canceled", err)
	}
}
