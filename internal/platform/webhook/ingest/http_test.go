package ingest_test

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestNewRequiresCompleteIntake(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	verify := func(http.Header, []byte) ingest.Notice[string] { return ingest.Notice[string]{} }
	same := func(a, b string) bool { return a == b }
	valid := ingest.Config[string]{
		MaxBytes:      1024,
		CommitReserve: time.Second,
		Verify:        verify,
		Equivalent:    same,
	}

	cases := []struct {
		name string
		pool *pgxpool.Pool
		cfg  ingest.Config[string]
	}{
		{name: "nil_pool", pool: nil, cfg: valid},
		{name: "zero_config", pool: pool, cfg: ingest.Config[string]{}},
		{name: "zero_max_bytes", pool: pool, cfg: ingest.Config[string]{MaxBytes: 0, CommitReserve: time.Second, Verify: verify, Equivalent: same}},
		{name: "negative_max_bytes", pool: pool, cfg: ingest.Config[string]{MaxBytes: -1, CommitReserve: time.Second, Verify: verify, Equivalent: same}},
		{name: "zero_commit_reserve", pool: pool, cfg: ingest.Config[string]{MaxBytes: 1024, CommitReserve: 0, Verify: verify, Equivalent: same}},
		{name: "reserve_equals_timeout", pool: pool, cfg: ingest.Config[string]{MaxBytes: 1024, CommitReserve: postgres.DefaultWriteBudget().Timeout, Verify: verify, Equivalent: same}},
		{name: "reserve_exceeds_headroom", pool: pool, cfg: ingest.Config[string]{MaxBytes: 1024, CommitReserve: 2 * time.Second, Verify: verify, Equivalent: same}},
		{name: "nil_verify", pool: pool, cfg: ingest.Config[string]{MaxBytes: 1024, CommitReserve: time.Second, Equivalent: same}},
		{name: "nil_equivalent", pool: pool, cfg: ingest.Config[string]{MaxBytes: 1024, CommitReserve: time.Second, Verify: verify}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if h, err := ingest.New(t.Context(), tc.pool, tc.cfg); h != nil || !errors.Is(err, ingest.ErrConfig) {
				t.Fatalf("New(%s) = (%v, %v), want (nil, ErrConfig)", tc.name, h, err)
			}
		})
	}

	if h, err := ingest.New(t.Context(), pool, valid); h != nil || err == nil || errors.Is(err, ingest.ErrConfig) {
		t.Fatalf("valid intake args on closed pool = (%v, %v), want non-ErrConfig access failure", h, err)
	}
}
