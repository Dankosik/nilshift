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

func TestWriteTimeoutReserveBoundary(t *testing.T) {
	b := budget.DefaultWrite()
	if b.ValidateTimeout(600) == nil || b.ValidateTimeout(601) != nil ||
		b.ValidateTimeout(math.MaxInt64) == nil || b.Reserve() != 600*time.Millisecond {
		t.Fatal("incorrect write deadline")
	}
	b.CommitReserve = 551*time.Millisecond - time.Nanosecond
	if b.ValidateTimeout(601) != nil {
		t.Fatal("lost positive fractional work budget")
	}
	b.CommitReserve++
	if b.ValidateTimeout(601) == nil {
		t.Fatal("accepted empty work budget")
	}
}

func TestWriteFullReserve(t *testing.T) {
	b := budget.DefaultWrite()
	b.MinimumRequest = 900 * time.Millisecond
	if b.FullReserve() != 1400*time.Millisecond || b.Reserve() != 900*time.Millisecond {
		t.Errorf("short minimum: full=%v reserve=%v", b.FullReserve(), b.Reserve())
	}
	b.MinimumRequest = 2 * time.Second
	if b.FullReserve() != 2*time.Second || b.Reserve() != 2*time.Second {
		t.Errorf("long minimum: full=%v reserve=%v", b.FullReserve(), b.Reserve())
	}
	b.Timeout = math.MaxInt64
	if got := b.FullReserve(); got != math.MaxInt64 {
		t.Errorf("overflowing timeout: full=%v", got)
	}
}
