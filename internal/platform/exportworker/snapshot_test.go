package exportworker

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

func TestSnapshotRejectsPartialResults(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra bool
		want  string
	}{{"limit", false, "abcd"}, {"overflow", true, ""}} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := func(ctx context.Context, tenant, user, filter string, dst io.Writer) (time.Time, error) {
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
				return time.Now(), nil
			}
			got, err := capture(t.Context(), 4, snapshot, "tenant", "user", "filter")
			if err != nil || string(got.data) != tc.want || (got.failure == "result_too_large") != tc.extra || (got.at == nil) != tc.extra {
				t.Fatalf("result %+v, %v", got, err)
			}
		})
	}
	interrupted := errors.New("source interrupted")
	_, err := capture(t.Context(), 4, func(context.Context, string, string, string, io.Writer) (time.Time, error) {
		return time.Time{}, interrupted
	}, "tenant", "user", "filter")
	if !errors.Is(err, interrupted) {
		t.Fatalf("lost interruption: %v", err)
	}
}
