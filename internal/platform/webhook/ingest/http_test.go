package ingest_test

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestNewRequiresCompleteIntake(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	verify := func(http.Header, []byte) ingest.Notice[string] { return ingest.Notice[string]{} }
	same := func(a, b string) bool { return a == b }
	reject := func(h http.Handler, err error) {
		t.Helper()
		if h != nil || !errors.Is(err, ingest.ErrConfig) {
			t.Fatalf("incomplete intake: %v, %v", h, err)
		}
	}
	reject(ingest.New(t.Context(), nil, 1024, time.Second, verify, same))
	reject(ingest.New(t.Context(), pool, 0, time.Second, verify, same))
	reject(ingest.New(t.Context(), pool, 1024, 0, verify, same))
	reject(ingest.New(t.Context(), pool, 1024, postgres.DefaultWriteBudget().Timeout, verify, same))
	reject(ingest.New(t.Context(), pool, 1024, 2*time.Second, verify, same))
	reject(ingest.New(t.Context(), pool, 1024, time.Second, nil, same))
	reject(ingest.New(t.Context(), pool, 1024, time.Second, verify, nil))
	if h, err := ingest.New(t.Context(), pool, 1024, time.Second, verify, same); h != nil || err == nil || errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("valid intake args on closed pool = (%v, %v), want non-ErrConfig access failure", h, err)
	}
}
