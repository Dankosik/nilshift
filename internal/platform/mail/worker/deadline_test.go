package mailworker

import (
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
)

func TestQuotaWakeHonorsProviderAndDeliveryWindow(t *testing.T) {
	now := time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	for _, tc := range []struct {
		name                    string
		delay, remaining, floor time.Duration
	}{
		{"calendar_only", 0, 2 * time.Hour, time.Hour},
		{"shorter_hint", time.Minute, 2 * time.Hour, time.Hour},
		{"longer_hint", 90 * time.Minute, 2 * time.Hour, 90 * time.Minute},
		{"narrow_window", 0, time.Hour + time.Second, time.Hour},
		{"expires_before_reset", 0, 20 * time.Minute, 20 * time.Minute},
		{"expires_before_hint", 3 * time.Hour, 2 * time.Hour, 2 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadline := now.Add(tc.remaining)
			wake := quotaWake(now, deadline, &mail.RateLimitError{QuotaResetAt: reset, RetryAfter: tc.delay})
			if tc.remaining == tc.floor {
				if !wake.Equal(deadline) {
					t.Fatalf("expiry wake at %v, want %v", wake, deadline)
				}
				return
			}
			if spread := wake.Sub(now.Add(tc.floor)); spread <= 0 || spread > 30*time.Second || !wake.Before(deadline) {
				t.Fatalf("unexpected wake at %v with spread %v", wake, spread)
			}
		})
	}
}

func TestDeliveryAttemptExpiry(t *testing.T) {
	deadline := time.Unix(1_000, 0)
	attempt := deliveryAttempt{sendDeadline: deadline}
	if attempt.expiredAt(deadline.Add(-time.Nanosecond)) {
		t.Fatal("delivery expired before its deadline")
	}
	if !attempt.expiredAt(deadline) {
		t.Fatal("delivery remained eligible at its deadline")
	}
	if !attempt.expiredAt(deadline.Add(time.Nanosecond)) {
		t.Fatal("delivery remained eligible after its deadline")
	}
}
