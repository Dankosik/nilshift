package mailstate_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail/mailstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

type stubRow func(...any) error

func (r stubRow) Scan(dest ...any) error { return r(dest...) }

type stubDB struct {
	query string
	args  []any
	row   stubRow
}

func (db *stubDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	db.query, db.args = sql, args
	return db.row
}

type valueDB struct {
	row stubRow
}

func (db valueDB) QueryRow(context.Context, string, ...any) pgx.Row {
	return db.row
}

func assign[T any](t *testing.T, dst any, val T) {
	t.Helper()
	p, ok := dst.(*T)
	if !ok {
		t.Fatalf("scan dest = %T, want *%T", dst, val)
	}
	*p = val
}

func assignResult(t *testing.T, dest []any, want mailstate.Result) {
	t.Helper()
	if len(dest) != 5 {
		t.Fatalf("scan destinations = %d, want 5", len(dest))
	}
	assign(t, dest[0], want.Status)
	assign(t, dest[1], want.Accepted)
	assign(t, dest[2], want.Delivered)
	assign(t, dest[3], want.DeliveredAt)
	assign(t, dest[4], want.UnderReview)
}

func TestCurrentDecodesResultAndClearsPartialScanOnError(t *testing.T) {
	t.Parallel()
	deliveredAt := time.Date(2026, 3, 4, 18, 35, 12, 0, time.UTC)

	for _, tc := range []struct {
		name string
		key  string
		want mailstate.Result
	}{
		{"accepted_under_review", "ready/rental-1", mailstate.Result{Status: mailstate.Sent, Accepted: true, UnderReview: true}},
		{"delivered_only", "ready/rental-2", mailstate.Result{Status: mailstate.Sent, Accepted: true, Delivered: true, DeliveredAt: &deliveredAt}},
		{"pending_zero", "ready/rental-3", mailstate.Result{Status: mailstate.Pending}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := &stubDB{row: func(dest ...any) error {
				assignResult(t, dest, tc.want)
				return nil
			}}
			got, err := mailstate.Current(t.Context(), db, tc.key)
			if err != nil {
				t.Fatalf("Current returned error: %v", err)
			}
			if !strings.Contains(db.query, "app.mail_status") || len(db.args) != 1 || db.args[0] != tc.key {
				t.Fatalf("unexpected query=%q args=%v", db.query, db.args)
			}
			if got != tc.want {
				t.Fatalf("Current = %+v, want %+v", got, tc.want)
			}
		})
	}

	t.Run("errors_clear_partial_scan", func(t *testing.T) {
		t.Parallel()
		scanErr := errors.New("corrupt column")
		for _, wantErr := range []error{pgx.ErrNoRows, scanErr} {
			db := &stubDB{row: func(dest ...any) error {
				assignResult(t, dest, mailstate.Result{Status: mailstate.Sent, Accepted: true, DeliveredAt: &deliveredAt})
				return wantErr
			}}
			got, err := mailstate.Current(t.Context(), db, "missing")
			if !errors.Is(err, wantErr) || got != (mailstate.Result{}) {
				t.Fatalf("Current = (%+v, %v), want zero result and %v", got, err, wantErr)
			}
		}
	})
	t.Run("nil_querier_fails_closed", func(t *testing.T) {
		t.Parallel()
		var typedNilPool *pgxpool.Pool
		for name, db := range map[string]mailstate.RowQuerier{
			"untyped_nil":    nil,
			"typed_nil_pool": typedNilPool,
		} {
			got, err := mailstate.Current(t.Context(), db, "ready/rental-1")
			if !errors.Is(err, postgres.ErrTarget) || got != (mailstate.Result{}) {
				t.Fatalf("Current(%s) = (%+v, %v), want zero result and postgres.ErrTarget", name, got, err)
			}
		}
	})
	t.Run("value_receiver_querier", func(t *testing.T) {
		t.Parallel()
		want := mailstate.Result{Status: mailstate.Pending}
		db := valueDB{row: func(dest ...any) error {
			assignResult(t, dest, want)
			return nil
		}}
		got, err := mailstate.Current(t.Context(), db, "ready/rental-4")
		if err != nil || got != want {
			t.Fatalf("Current(valueDB) = (%+v, %v), want (%+v, nil)", got, err, want)
		}
	})
}

func TestCheckAccessFailsClosed(t *testing.T) {
	t.Parallel()
	if err := mailstate.CheckAccess(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckAccess(nil) = %v, want postgres.ErrTarget", err)
	}
	pool := postgrestest.ClosedPool(t)
	if err := mailstate.CheckAccess(t.Context(), pool); err == nil || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckAccess on closed pool = %v, want non-target error", err)
	}
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := mailstate.CheckAccess(expired, pool); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CheckAccess with expired context = %v, want context.DeadlineExceeded", err)
	}
}
