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

	"example.com/backend/internal/platform/exportjob"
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
	for _, tc := range []struct {
		name, data, failure string
		extra, revoked      bool
	}{
		{name: "limit", data: "abcd"},
		{name: "overflow", failure: "result_too_large", extra: true},
		{name: "revoked_after_overflow", failure: "access_revoked", extra: true, revoked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := func(_ context.Context, owner exportjob.Actor, filter string, dst io.Writer) (time.Time, error) {
				if owner != actor || filter != "filter" {
					t.Fatalf("snapshot got owner %+v and filter %q", owner, filter)
				}
				if _, err := io.WriteString(dst, "abcd"); err != nil {
					t.Fatal(err)
				}
				if tc.extra {
					if n, err := io.WriteString(dst, "!"); n != 0 || err == nil {
						t.Fatalf("overflow returned %d, %v", n, err)
					}
					if _, err := dst.Write(nil); err == nil {
						t.Fatal("writer forgot previous overflow")
					}
				}
				if tc.revoked {
					return time.Time{}, ErrAccessRevoked
				}
				return time.Now(), nil
			}
			got, err := capture(t.Context(), 4, snapshot, actor, "filter")
			if err != nil || string(got.data) != tc.data || got.failure != tc.failure || (got.at == nil) != (tc.failure != "") {
				t.Fatalf("result %+v, %v", got, err)
			}
		})
	}
	interrupted := errors.New("source interrupted")
	_, err := capture(t.Context(), 4, func(context.Context, exportjob.Actor, string, io.Writer) (time.Time, error) {
		return time.Time{}, interrupted
	}, actor, "filter")
	if !errors.Is(err, interrupted) {
		t.Fatalf("lost interruption: %v", err)
	}
}
