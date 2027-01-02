package exportworker

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/postgres"
)

func TestCSVCompletesBufferedRecord(t *testing.T) {
	write := CSV(func(_ context.Context, _ pgx.Tx, _ exportjob.Actor, _ string, w *csv.Writer) error {
		return w.Write([]string{"north", "12"})
	})
	var dst bytes.Buffer
	if err := write(t.Context(), nil, exportjob.Actor{}, "", &dst); err != nil || dst.String() != "north,12\n" {
		t.Fatalf("CSV %q, error %v", dst.String(), err)
	}
	r, w := io.Pipe()
	_ = r.Close()
	defer w.Close()
	if err := write(t.Context(), nil, exportjob.Actor{}, "", w); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("flush error = %v", err)
	}
}

func TestSnapshotRejectsPartialResults(t *testing.T) {
	actor := exportjob.Actor{TenantID: "tenant", UserID: "user"}
	run := generation[string]{owner: actor, filter: "filter"}
	for _, tc := range []struct {
		name, data, failure string
		extra, revoked      bool
	}{
		{name: "limit", data: "abcd"},
		{name: "overflow", failure: exportjob.FailureResultTooLarge, extra: true},
		{name: "revoked_after_overflow", failure: exportjob.FailureAccessRevoked, extra: true, revoked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := func(_ context.Context, owner exportjob.Actor, filter string, dst io.Writer) (time.Time, error) {
				if owner != actor || filter != "filter" {
					t.Fatalf("snapshot got owner %+v and filter %q", owner, filter)
				}
				if _, err := io.WriteString(dst, "ab"); err != nil {
					t.Fatal(err)
				}
				if _, err := io.WriteString(dst, "cd"); err != nil {
					t.Fatal(err)
				}
				if tc.extra {
					if n, err := io.WriteString(dst, "!"); n != 0 || !errors.Is(err, io.ErrShortWrite) {
						t.Fatalf("overflow returned %d, %v", n, err)
					}
					if _, err := dst.Write(nil); !errors.Is(err, io.ErrShortWrite) {
						t.Fatal("writer forgot previous overflow")
					}
				}
				if tc.revoked {
					return time.Time{}, ErrAccessRevoked
				}
				return time.Now(), nil
			}
			got, err := run.capture(t.Context(), snapshot, 4)
			if err != nil || string(got.data) != tc.data || got.failureCode != tc.failure || (got.snapshotAt == nil) != (tc.failure != "") {
				t.Fatalf("result %+v, %v", got, err)
			}
		})
	}
	t.Run("lazy_allocation_for_small_snapshot", func(t *testing.T) {
		got, err := run.capture(t.Context(), func(_ context.Context, _ exportjob.Actor, _ string, dst io.Writer) (time.Time, error) {
			_, err := io.WriteString(dst, "ok\n")
			return time.Now(), err
		}, 1<<20)
		if err != nil || string(got.data) != "ok\n" || got.failureCode != "" {
			t.Fatalf("capture = (%+v, %v), want ok payload", got, err)
		}
		if cap(got.data) >= 1<<20 {
			t.Fatalf("small snapshot eagerly allocated cap=%d for 1 MiB limit", cap(got.data))
		}
	})
	interrupted := errors.New("source interrupted")
	_, err := run.capture(t.Context(), func(context.Context, exportjob.Actor, string, io.Writer) (time.Time, error) {
		return time.Time{}, interrupted
	}, 4)
	if !errors.Is(err, interrupted) {
		t.Fatalf("lost interruption: %v", err)
	}
}

func TestSnapshotRequiresTimeAndData(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   time.Time
		data string
	}{
		{name: "missing_time", data: "row\n"},
		{name: "empty_file", at: time.Now()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := func(_ context.Context, _ exportjob.Actor, _ string, dst io.Writer) (time.Time, error) {
				_, err := io.WriteString(dst, tc.data)
				return tc.at, err
			}
			got, err := generation[string]{}.capture(t.Context(), snapshot, 16)
			if !errors.Is(err, postgres.ErrTarget) || got.data != nil || got.snapshotAt != nil || got.failureCode != "" {
				t.Fatalf("incomplete snapshot = %+v, %v", got, err)
			}
		})
	}
}
