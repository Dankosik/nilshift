package ingest_test

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/webhook/ingest"
)

func TestNewRequiresCompleteIntake(t *testing.T) {
	pool := &pgxpool.Pool{}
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
	reject(ingest.New(t.Context(), pool, 1024, time.Second, nil, same))
	reject(ingest.New(t.Context(), pool, 1024, time.Second, verify, nil))
}
