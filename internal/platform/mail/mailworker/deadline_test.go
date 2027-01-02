package mailworker

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailstate"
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
			if delay := row.retryDelay(attempt, sendFailure{quotaReset: limit}); delay < 15*time.Second || delay >= 30*time.Second {
				t.Fatalf("database offset %v: retry after %v outside eligible window", offset, delay)
			}
			attempt.sendBy = dbNow.Add(10 * time.Second)
			if delay := row.retryDelay(attempt, sendFailure{quotaReset: limit}); delay != 10*time.Second {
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
	attempt := deliveryRow{status: mailstate.Pending, localSendBy: deadline}
	if !attempt.canPrepare(deadline.Add(-time.Nanosecond)) {
		t.Fatal("delivery expired before its deadline")
	}
	if attempt.canPrepare(deadline) {
		t.Fatal("delivery remained eligible at its deadline")
	}
	if attempt.canPrepare(deadline.Add(time.Nanosecond)) {
		t.Fatal("delivery remained eligible after its deadline")
	}
	attempt.status = mailstate.Sent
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

func TestClassifySendFailure(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	deadline := now.Add(10 * time.Minute)

	for _, tc := range []struct {
		name        string
		err         error
		wantCode    reason.Error
		wantLastErr string
		wantPerm    bool
		wantSnooze  bool
		wantDelay   time.Duration
		wantRetryAt time.Time
	}{
		{
			name:        "permanent",
			err:         mail.ErrPermanent,
			wantCode:    mail.ErrPermanent,
			wantLastErr: "mail_permanent",
			wantPerm:    true,
		},
		{
			name:        "in_progress",
			err:         mail.ErrInProgress,
			wantCode:    mail.ErrRetryable,
			wantLastErr: "mail_in_progress",
			wantSnooze:  true,
			wantDelay:   inProgressDelay,
		},
		{
			name:        "request_rate_retry_after",
			err:         &mail.RateLimitError{Kind: mail.RequestRate, RetryAfter: 5 * time.Second},
			wantCode:    mail.ErrRateLimited,
			wantLastErr: "mail_rate_limited",
			wantSnooze:  true,
			wantDelay:   5 * time.Second,
			wantRetryAt: now.Add(5 * time.Second),
		},
		{
			name:        "request_rate_clamped_to_deadline",
			err:         &mail.RateLimitError{Kind: mail.RequestRate, RetryAfter: time.Hour},
			wantCode:    mail.ErrRateLimited,
			wantLastErr: "mail_rate_limited",
			wantSnooze:  true,
			wantDelay:   time.Hour,
			wantRetryAt: deadline,
		},
		{
			name:        "daily_quota_retry_after_only",
			err:         &mail.RateLimitError{Kind: mail.DailyQuota, RetryAfter: 2 * time.Minute},
			wantCode:    mail.ErrDailyQuota,
			wantLastErr: "mail_daily_quota_exceeded",
			wantRetryAt: now.Add(2 * time.Minute),
		},
		{
			name:        "rate_limit_without_retry_after",
			err:         &mail.RateLimitError{Kind: mail.RequestRate},
			wantCode:    mail.ErrRateLimited,
			wantLastErr: "mail_rate_limited",
		},
		{
			name:        "typed_nil_rate_limit",
			err:         (*mail.RateLimitError)(nil),
			wantCode:    mail.ErrRateLimited,
			wantLastErr: "mail_rate_limited",
		},
		{
			name:        "smtp_auth",
			err:         reason.ErrSMTPAuth,
			wantCode:    reason.ErrSMTPAuth,
			wantLastErr: "mail_smtp_auth",
		},
		{
			name:        "unknown_error_falls_back_to_retryable",
			err:         errors.New("temporary transport failure"),
			wantCode:    mail.ErrRetryable,
			wantLastErr: "mail_retryable",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classifySendFailure(tc.err, now, deadline)
			if got.code != tc.wantCode || got.lastErrorCode != tc.wantLastErr ||
				got.permanent != tc.wantPerm || got.shouldSnooze() != tc.wantSnooze ||
				got.snoozeDelay != tc.wantDelay || !got.fallbackRetry.Equal(tc.wantRetryAt) {
				t.Fatalf("classifySendFailure(%v) = %+v", tc.err, got)
			}
		})
	}
	quotaLimit := &mail.RateLimitError{Kind: mail.MonthlyQuota, QuotaResetAt: now.Add(2 * time.Minute)}
	quotaFailure := classifySendFailure(quotaLimit, now, deadline)
	if quotaFailure.code != mail.ErrMonthlyQuota || quotaFailure.lastErrorCode != "mail_monthly_quota_exceeded" ||
		quotaFailure.quotaReset != quotaLimit || !quotaFailure.shouldSnooze() ||
		!quotaFailure.fallbackRetry.After(quotaLimit.QuotaResetAt) || !quotaFailure.fallbackRetry.Before(deadline) {
		t.Fatalf("classifySendFailure(quota reset) = %+v", quotaFailure)
	}
}

func TestRetryDelayBackoffAndZeroCountSafety(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		row := readyDelivery{dbSendBy: now.Add(time.Hour)}
		failure := sendFailure{snoozeDelay: time.Second}
		for _, tc := range []struct {
			count int64
			want  time.Duration
		}{
			{0, time.Second},
			{1, time.Second},
			{2, 2 * time.Second},
			{3, 4 * time.Second},
			{4, 8 * time.Second},
			{5, 16 * time.Second},
			{10, 16 * time.Second},
		} {
			attempt := sendAttempt{count: tc.count, dbNow: now, sendBy: now.Add(time.Hour)}
			if got := row.retryDelay(attempt, failure); got != tc.want {
				t.Errorf("retryDelay(count=%d) = %v, want %v", tc.count, got, tc.want)
			}
		}
		attempt := sendAttempt{count: 1, dbNow: now, sendBy: now.Add(time.Hour)}
		if got := row.retryDelay(attempt, sendFailure{snoozeDelay: inProgressDelay}); got != inProgressDelay {
			t.Fatalf("retryDelay(snooze floor) = %v, want %v", got, inProgressDelay)
		}
		tightAttempt := sendAttempt{count: 5, dbNow: now, sendBy: now.Add(5 * time.Second)}
		if got := row.retryDelay(tightAttempt, sendFailure{snoozeDelay: inProgressDelay}); got != 5*time.Second {
			t.Fatalf("retryDelay(clamped to deadline) = %v, want 5s", got)
		}
		expiredAttempt := sendAttempt{count: 1, dbNow: now, sendBy: now.Add(-5 * time.Second)}
		if got := row.retryDelay(expiredAttempt, sendFailure{snoozeDelay: inProgressDelay}); got != 0 {
			t.Fatalf("retryDelay(past deadline) = %v, want 0", got)
		}
	})
}
