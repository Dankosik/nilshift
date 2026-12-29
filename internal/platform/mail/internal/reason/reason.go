package reason

type Error uint8

const (
	ErrRetryable Error = iota + 1
	ErrPermanent
	ErrRateLimited
	ErrRenderFailed
	ErrRecipientMissing
	ErrSourceUnavailable
	ErrDailyQuota
	ErrMonthlyQuota
	ErrSMTPAuth
)

func (e Error) Error() string {
	switch e {
	case ErrRetryable:
		return "mail_retryable"
	case ErrPermanent:
		return "mail_permanent"
	case ErrRateLimited:
		return "mail_rate_limited"
	case ErrRenderFailed:
		return "mail_render_failed"
	case ErrRecipientMissing:
		return "mail_recipient_missing"
	case ErrSourceUnavailable:
		return "mail_source_unavailable"
	case ErrDailyQuota:
		return "mail_daily_quota_exceeded"
	case ErrMonthlyQuota:
		return "mail_monthly_quota_exceeded"
	case ErrSMTPAuth:
		return "mail_smtp_auth"
	}
	return ""
}

func (e Error) JobReason() string { return e.Error() }

func (e Error) Is(target error) bool {
	return e == ErrSMTPAuth && target == ErrRetryable
}
