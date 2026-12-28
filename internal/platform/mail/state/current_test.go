package mailstate_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	mailstate "example.com/backend/internal/platform/mail/state"
)

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

type stubDB struct {
	query string
	args  []any
	row   pgx.Row
}

func (db *stubDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	db.query = sql
	db.args = args
	return db.row
}

func assignResult(t *testing.T, dest []any, want mailstate.Result) {
	t.Helper()
	if len(dest) != 5 {
		t.Fatalf("scan destinations = %d, want 5", len(dest))
	}
	status, ok := dest[0].(*mailstate.Status)
	if !ok {
		t.Fatalf("dest[0] = %T, want *mailstate.Status", dest[0])
	}
	accepted, ok := dest[1].(*bool)
	if !ok {
		t.Fatalf("dest[1] = %T, want *bool", dest[1])
	}
	delivered, ok := dest[2].(*bool)
	if !ok {
		t.Fatalf("dest[2] = %T, want *bool", dest[2])
	}
	deliveredAt, ok := dest[3].(**time.Time)
	if !ok {
		t.Fatalf("dest[3] = %T, want **time.Time", dest[3])
	}
	underReview, ok := dest[4].(*bool)
	if !ok {
		t.Fatalf("dest[4] = %T, want *bool", dest[4])
	}
	*status = want.Status
	*accepted = want.Accepted
	*delivered = want.Delivered
	*deliveredAt = want.DeliveredAt
	*underReview = want.UnderReview
}

func TestCurrentDecodesResultAndClearsPartialScanOnError(t *testing.T) {
	t.Parallel()
	deliveredAt := time.Date(2026, 3, 4, 18, 35, 12, 0, time.UTC)

	t.Run("delivered_and_under_review", func(t *testing.T) {
		t.Parallel()
		want := mailstate.Result{
			Status:      mailstate.Sent,
			Accepted:    true,
			Delivered:   true,
			DeliveredAt: &deliveredAt,
			UnderReview: true,
		}
		db := &stubDB{row: stubRow{scan: func(dest ...any) error {
			assignResult(t, dest, want)
			return nil
		}}}
		got, err := mailstate.Current(t.Context(), db, "ready/rental-1")
		if err != nil {
			t.Fatalf("Current returned error: %v", err)
		}
		if !strings.Contains(db.query, "app.mail_status") || len(db.args) != 1 || db.args[0] != "ready/rental-1" {
			t.Fatalf("unexpected query=%q args=%v", db.query, db.args)
		}
		if got.Status != want.Status || !got.Accepted || !got.Delivered || !got.UnderReview ||
			got.DeliveredAt == nil || !got.DeliveredAt.Equal(deliveredAt) {
			t.Fatalf("Current = %+v", got)
		}
	})

	t.Run("pending_without_timestamp", func(t *testing.T) {
		t.Parallel()
		want := mailstate.Result{Status: mailstate.Pending}
		db := &stubDB{row: stubRow{scan: func(dest ...any) error {
			assignResult(t, dest, want)
			return nil
		}}}
		got, err := mailstate.Current(t.Context(), db, "ready/rental-2")
		if err != nil || got != want {
			t.Fatalf("Current = (%+v, %v), want pending zero-evidence result", got, err)
		}
	})

	t.Run("missing_row_preserves_err_no_rows", func(t *testing.T) {
		t.Parallel()
		db := &stubDB{row: stubRow{scan: func(...any) error { return pgx.ErrNoRows }}}
		got, err := mailstate.Current(t.Context(), db, "missing")
		if !errors.Is(err, pgx.ErrNoRows) || got != (mailstate.Result{}) {
			t.Fatalf("Current = (%+v, %v), want zero result and pgx.ErrNoRows", got, err)
		}
	})

	t.Run("partial_scan_failure_returns_zero_result", func(t *testing.T) {
		t.Parallel()
		scanErr := errors.New("corrupt column")
		db := &stubDB{row: stubRow{scan: func(dest ...any) error {
			assignResult(t, dest, mailstate.Result{
				Status:      mailstate.Sent,
				Accepted:    true,
				Delivered:   true,
				DeliveredAt: &deliveredAt,
				UnderReview: true,
			})
			return scanErr
		}}}
		got, err := mailstate.Current(t.Context(), db, "ready/rental-3")
		if !errors.Is(err, scanErr) || got != (mailstate.Result{}) {
			t.Fatalf("Current = (%+v, %v), want zero result and %v", got, err, scanErr)
		}
	})
}

func TestCheckAccessFailsClosed(t *testing.T) {
	t.Parallel()
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/mail?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	if err := mailstate.CheckAccess(t.Context(), pool); err == nil {
		t.Fatal("CheckAccess succeeded on closed pool")
	}
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := mailstate.CheckAccess(expired, pool); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CheckAccess with expired context = %v, want context.DeadlineExceeded", err)
	}
}
