package reason_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/mail/internal/reason"
)

func TestJobReasonCodes(t *testing.T) {
	for _, tc := range []struct {
		err  reason.Error
		code string
	}{
		{reason.ErrRetryable, "mail_retryable"},
		{reason.ErrPermanent, "mail_permanent"},
		{reason.ErrRateLimited, "mail_rate_limited"},
		{reason.ErrDailyQuota, "mail_daily_quota_exceeded"},
		{reason.ErrMonthlyQuota, "mail_monthly_quota_exceeded"},
		{reason.ErrRenderFailed, "mail_render_failed"},
		{reason.ErrRecipientMissing, "mail_recipient_missing"},
		{reason.ErrSourceUnavailable, "mail_source_unavailable"},
		{reason.ErrSMTPAuth, "mail_smtp_auth"},
		{0, ""},
		{255, ""},
	} {
		if got := tc.err.JobReason(); got != tc.code {
			t.Errorf("reason %d produced %q, want %q", tc.err, got, tc.code)
		}
	}
	if !errors.Is(reason.ErrSMTPAuth, reason.ErrRetryable) || errors.Is(reason.ErrPermanent, reason.ErrRetryable) {
		t.Fatal("unexpected retryable matching for SMTP auth / permanent errors")
	}
}
