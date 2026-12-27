package budget_test

import (
	"math"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
)

func TestWriteValidationIdentifiesFirstInvalidField(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*budget.Write)
		field  string
	}{
		{"zero_profile", func(b *budget.Write) { *b = budget.Write{} }, "AcquireTimeout"},
		{"slow_acquire_threshold", func(b *budget.Write) { b.SlowAcquireThreshold = 0 }, "SlowAcquireThreshold"},
		{"commit_reserve", func(b *budget.Write) { b.CommitReserve = 0 }, "CommitReserve"},
		{"no_work_time", func(b *budget.Write) { b.Timeout = b.CommitReserve }, "Timeout"},
		{"caller_reserve_overflow", func(b *budget.Write) { b.Timeout = math.MaxInt64 }, "Timeout"},
		{"minimum_request", func(b *budget.Write) { b.MinimumRequest = -time.Nanosecond }, "MinimumRequest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := budget.DefaultWrite()
			if err := profile.Validate(); err != nil {
				t.Fatalf("default budget: %v", err)
			}
			tc.change(&profile)
			err := profile.ValidateTimeout(2000)
			want := configerr.Detail{Component: "write", Field: tc.field, Reason: "out_of_range"}
			if got, ok := configerr.Details(err); !ok || got != want {
				t.Fatalf("invalid budget: %v, want %v", err, want)
			}
		})
	}
}
