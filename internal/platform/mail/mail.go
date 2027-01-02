// Package mail defines core email delivery types, sender and header
// validation, send-timeout bounds, and provider error classification shared
// across mail producers, workers, and transport clients.
package mail

import (
	"errors"
	netmail "net/mail"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// EntityRefHeader is the outbound header carrying the delivery UUID for thread separation and provider correlation.
	EntityRefHeader = "X-Entity-Ref-ID"
	// DeliveryIDTag is the provider tag key carrying the delivery UUID.
	DeliveryIDTag = "delivery_id"
	// MaxMessageIDBytes caps provider message IDs stored in delivery receipts.
	MaxMessageIDBytes = 256

	maxDeliveryIDBytes   = 256
	maxProviderNameBytes = 64
)

var templateNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// TemplateRef identifies an immutable mail template by lowercase name and
// positive version number.
type TemplateRef struct {
	Name    string
	Version int64
}

// Validate checks that Name matches ^[a-z0-9][a-z0-9_-]{0,63}$ and Version >= 1.
func (t TemplateRef) Validate() error {
	if !templateNamePattern.MatchString(t.Name) {
		return errors.New("TemplateName")
	}
	if t.Version < 1 {
		return errors.New("TemplateVersion")
	}
	return nil
}

// Message is a rendered outbound email ready for a transport client.
type Message struct {
	DeliveryID      string
	From            string
	ReplyTo         string
	To              string
	Subject         string
	Text            string
	HTML            string
	TemplateName    string
	TemplateVersion int64
}

// ValidDeliveryHeaders reports whether DeliveryID, To (bare email), and Subject
// are non-empty, clean, and within bounds.
func (m Message) ValidDeliveryHeaders() bool {
	return strict.CleanBounded(m.DeliveryID, maxDeliveryIDBytes) && strict.ValidBareEmail(m.To) &&
		m.Subject != "" && strict.CleanText(m.Subject)
}

// ValidUTF8Bodies reports whether Text and HTML contain valid UTF-8.
func (m Message) ValidUTF8Bodies() bool {
	return utf8.ValidString(m.Text) && utf8.ValidString(m.HTML)
}

// ParseSender parses a single RFC 5322 sender address after rejecting control
// characters or unsafe text. It returns nil if raw is invalid.
func ParseSender(raw string) *netmail.Address {
	if !strict.CleanText(raw) {
		return nil
	}
	addr, err := netmail.ParseAddress(raw)
	if err != nil {
		return nil
	}
	return addr
}

// Receipt records provider acceptance of an outbound email.
type Receipt struct {
	Provider  string
	MessageID string
}

// Valid reports whether Provider and MessageID are clean, non-empty, and within
// storage limits.
func (r Receipt) Valid() bool {
	return strict.CleanBounded(r.Provider, maxProviderNameBytes) && strict.CleanBounded(r.MessageID, MaxMessageIDBytes)
}

// ValidResendEmailID reports whether id is a clean Resend email ID within 256
// bytes containing no spaces or '@'.
func ValidResendEmailID(id string) bool {
	return strict.CleanBounded(id, MaxMessageIDBytes) && !strings.ContainsAny(id, " @")
}

const (
	// DefaultSendTimeout is the default per-attempt provider send timeout when none is configured.
	DefaultSendTimeout = 5 * time.Second
	// MinSendTimeout is the lower bound accepted by ResolveSendTimeoutMillis.
	MinSendTimeout = 100 * time.Millisecond
	// MaxSendTimeout is the upper bound accepted by ResolveSendTimeoutMillis.
	MaxSendTimeout = 7 * time.Second
)

// ResolveSendTimeoutMillis resolves ms to DefaultSendTimeout when 0, or checks
// that it falls within [MinSendTimeout, MaxSendTimeout].
func ResolveSendTimeoutMillis(ms int64) (time.Duration, bool) {
	if ms == 0 {
		return DefaultSendTimeout, true
	}
	if ms < MinSendTimeout.Milliseconds() || ms > MaxSendTimeout.Milliseconds() {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

// ErrInProgress indicates the provider rejected a duplicate idempotent request
// because an earlier request with the same key is still running.
var ErrInProgress = errors.New("mail_in_progress")

const (
	// ErrRetryable classifies a transient provider or transport failure.
	ErrRetryable = reason.ErrRetryable
	// ErrPermanent classifies a non-retryable message or provider rejection.
	ErrPermanent = reason.ErrPermanent
	// ErrRateLimited classifies a provider request-rate limit (HTTP 429).
	ErrRateLimited = reason.ErrRateLimited
	// ErrDailyQuota classifies exhaustion of the provider's daily send quota.
	ErrDailyQuota = reason.ErrDailyQuota
	// ErrMonthlyQuota classifies exhaustion of the provider's monthly send quota.
	ErrMonthlyQuota = reason.ErrMonthlyQuota
)

// LimitKind distinguishes short-term request rate limits from daily and monthly
// provider send quotas.
type LimitKind uint8

const (
	// RequestRate indicates a per-window request rate limit.
	RequestRate LimitKind = iota + 1
	// DailyQuota indicates the provider's daily quota is exhausted.
	DailyQuota
	// MonthlyQuota indicates the provider's monthly quota is exhausted.
	MonthlyQuota
)

// RateLimitError carries provider retry timing for rate and quota rejections.
// errors.Is always matches ErrRateLimited, while Unwrap exposes the specific
// ErrRateLimited, ErrDailyQuota, or ErrMonthlyQuota sentinel.
type RateLimitError struct {
	Kind LimitKind
	// RetryAfter is the provider-requested wait parsed from Retry-After, if present.
	RetryAfter time.Duration
	// QuotaResetAt is the estimated UTC quota reset boundary for daily or monthly limits.
	QuotaResetAt time.Time
}

// Unwrap returns ErrRateLimited, ErrDailyQuota, or ErrMonthlyQuota according to Kind.
func (e *RateLimitError) Unwrap() error {
	if e == nil {
		return ErrRateLimited
	}
	switch e.Kind {
	case DailyQuota:
		return ErrDailyQuota
	case MonthlyQuota:
		return ErrMonthlyQuota
	case RequestRate:
		return ErrRateLimited
	default:
		return ErrRateLimited
	}
}

// Error returns the stable reason string for e's limit kind.
func (e *RateLimitError) Error() string { return e.Unwrap().Error() }

// JobReason returns the redacted worker job reason code for e.
func (e *RateLimitError) JobReason() string { return e.Error() }

// Is reports true when target is ErrRateLimited so callers can match all rate
// and quota limits uniformly.
func (*RateLimitError) Is(target error) bool {
	return target == ErrRateLimited
}
