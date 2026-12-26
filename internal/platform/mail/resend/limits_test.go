package resend

import (
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
)

func TestQuotaResetUsesUTCCalendar(t *testing.T) {
	for _, tc := range []struct {
		now, daily, monthly string
	}{
		{"2024-02-28T23:59:59Z", "2024-02-29", "2024-03-01"},
		{"2024-03-01T01:00:00+02:00", "2024-03-01", "2024-03-01"},
		{"2026-12-31T23:59:59Z", "2027-01-01", "2027-01-01"},
		{"2027-01-01T00:00:00Z", "2027-01-02", "2027-02-01"},
	} {
		now, err := time.Parse(time.RFC3339, tc.now)
		if err != nil {
			t.Fatal(err)
		}
		for kind, want := range map[mail.LimitKind]string{mail.DailyQuota: tc.daily, mail.MonthlyQuota: tc.monthly} {
			if got := nextQuotaReset(now, kind).Format(time.RFC3339); got != want+"T00:00:00Z" {
				t.Errorf("reset for %v at %s = %s, want %s midnight UTC", kind, tc.now, got, want)
			}
		}
	}
}
