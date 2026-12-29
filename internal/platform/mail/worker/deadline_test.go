package mailworker

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestFailedDeferralKeepsLocalDeadline(t *testing.T) {
	w := Worker{Pool: postgrestest.ClosedPool(t)}
	now := time.Now()
	source := now.Add(30 * time.Second)
	row := readyDelivery{
		prepared:    Prepared{}.LimitSendDeadline(source),
		dbSendBy:    now.Add(-time.Minute),
		localSendBy: now.Add(time.Minute),
	}
	for _, limit := range []*mail.RateLimitError{
		{Kind: mail.RequestRate, RetryAfter: time.Hour},
		{Kind: mail.DailyQuota, QuotaResetAt: now.Add(time.Hour)},
	} {
		job := &river.Job[mailenqueue.Args]{}
		err := w.handleSendError(t.Context(), job, &row, limit)
		if err == nil || !w.NextRetry(job).Equal(source) {
			t.Fatalf("failed deferral: %v, retry %v, want %v", err, w.NextRetry(job), source)
		}
	}
}

func TestQuotaDelayUsesRemainingDatabaseWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		limit := &mail.RateLimitError{QuotaResetAt: now.Add(15 * time.Second)}
		for _, offset := range []time.Duration{-2 * time.Minute, 0, 2 * time.Minute} {
			dbNow := now.Add(offset)
			row := readyDelivery{dbSendBy: dbNow.Add(time.Minute)}
			attempt := sendAttempt{count: 1, dbNow: dbNow, sendBy: dbNow.Add(30 * time.Second)}
			if delay := row.retryDelay(attempt, 0, limit); delay < 15*time.Second || delay >= 30*time.Second {
				t.Fatalf("database offset %v: retry after %v outside eligible window", offset, delay)
			}
			attempt.sendBy = dbNow.Add(10 * time.Second)
			if delay := row.retryDelay(attempt, 0, limit); delay != 10*time.Second {
				t.Fatalf("database offset %v: expiry after %v", offset, delay)
			}
		}
	})
}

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
			wake := resetWake(now, deadline, &mail.RateLimitError{QuotaResetAt: reset, RetryAfter: tc.delay})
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
	attempt := deliveryRow{status: "pending", localSendBy: deadline}
	if !attempt.canPrepare(deadline.Add(-time.Nanosecond)) {
		t.Fatal("delivery expired before its deadline")
	}
	if attempt.canPrepare(deadline) {
		t.Fatal("delivery remained eligible at its deadline")
	}
	if attempt.canPrepare(deadline.Add(time.Nanosecond)) {
		t.Fatal("delivery remained eligible after its deadline")
	}
	attempt.status = "sent"
	if attempt.canPrepare(deadline.Add(-time.Nanosecond)) {
		t.Fatal("sent delivery remained eligible before its deadline")
	}
}

func TestWorkerMaxDeliveryAge(t *testing.T) {
	created := time.Date(2026, 3, 4, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		maxAge   time.Duration
		deadline time.Time
		want     time.Time
	}{
		{"unbounded_preserves_long_deadline", 0, created.Add(48 * time.Hour), created.Add(48 * time.Hour)},
		{"age_limits_longer_deadline", 24 * time.Hour, created.Add(48 * time.Hour), created.Add(24 * time.Hour)},
		{"equal_window_preserved", 24 * time.Hour, created.Add(24 * time.Hour), created.Add(24 * time.Hour)},
		{"shorter_product_deadline_preserved", 24 * time.Hour, created.Add(time.Hour), created.Add(time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &Worker{MaxDeliveryAge: tc.maxAge}
			if got := w.sendBy(created, tc.deadline); !got.Equal(tc.want) {
				t.Fatalf("sendBy = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReadyDeliverySendDeadline(t *testing.T) {
	now := time.Unix(1_000, 0)
	for _, tc := range []struct {
		name        string
		delivery    time.Duration
		prepared    time.Time
		sendTimeout time.Duration
		want        time.Time
	}{
		{"default_without_prepared_deadline", time.Minute, time.Time{}, 0, now.Add(mail.DefaultSendTimeout)},
		{"delivery_only_limits_send", time.Second, time.Time{}, 0, now.Add(time.Second)},
		{"prepared_deadline_limits_send", 4 * time.Second, now.Add(2 * time.Second), 3 * time.Second, now.Add(2 * time.Second)},
		{"delivery_deadline_limits_send", time.Second, now.Add(2 * time.Second), 3 * time.Second, now.Add(time.Second)},
		{"send_timeout_limits_send", 3 * time.Second, now.Add(2 * time.Second), time.Second, now.Add(time.Second)},
		{"delivery_deadline_reached", 0, time.Time{}, time.Second, time.Time{}},
		{"prepared_deadline_reached", time.Second, now, time.Second, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := deliveryRow{localSendBy: now.Add(tc.delivery)}
			ready := readyDelivery{deliveryRow: row, prepared: Prepared{}.LimitSendDeadline(tc.prepared)}
			deadline, ok := ready.deadlineForSend(now, tc.sendTimeout)
			if ok != !tc.want.IsZero() || !deadline.Equal(tc.want) {
				t.Fatalf("deadline=%v eligible=%t, want %v", deadline, ok, tc.want)
			}
		})
	}
}
