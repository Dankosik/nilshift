package mail

import (
	"errors"
	netmail "net/mail"
	"regexp"
	"strings"
	"time"

	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/service/strict"
)

const (
	EntityRefHeader   = "X-Entity-Ref-ID"
	DeliveryIDTag     = "delivery_id"
	MaxMessageIDBytes = 256
)

var templateName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

type TemplateRef struct {
	Name    string
	Version int64
}

func (t TemplateRef) Validate() error {
	if !templateName.MatchString(t.Name) {
		return errors.New("TemplateName")
	}
	if t.Version < 1 {
		return errors.New("TemplateVersion")
	}
	return nil
}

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

func (m Message) ValidDeliveryHeaders() bool {
	return strict.CleanBounded(m.DeliveryID, 256) && strict.ValidBareEmail(m.To) &&
		m.Subject != "" && strict.CleanText(m.Subject)
}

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

type Receipt struct {
	Provider  string
	MessageID string
}

func (r Receipt) Valid() bool {
	return strict.CleanBounded(r.Provider, 64) && strict.CleanBounded(r.MessageID, MaxMessageIDBytes)
}

func ValidResendEmailID(id string) bool {
	return strict.CleanBounded(id, 256) && !strings.ContainsAny(id, " @")
}

const (
	DefaultSendTimeout = 5 * time.Second
	MinSendTimeout     = 100 * time.Millisecond
	MaxSendTimeout     = 7 * time.Second
)

func ResolveSendTimeoutMillis(ms int64) (time.Duration, bool) {
	if ms == 0 {
		return DefaultSendTimeout, true
	}
	if ms < MinSendTimeout.Milliseconds() || ms > MaxSendTimeout.Milliseconds() {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

var ErrInProgress = errors.New("mail_in_progress")

const (
	ErrRetryable    = reason.ErrRetryable
	ErrPermanent    = reason.ErrPermanent
	ErrRateLimited  = reason.ErrRateLimited
	ErrDailyQuota   = reason.ErrDailyQuota
	ErrMonthlyQuota = reason.ErrMonthlyQuota
)

type LimitKind uint8

const (
	RequestRate LimitKind = iota + 1
	DailyQuota
	MonthlyQuota
)

type RateLimitError struct {
	Kind         LimitKind
	RetryAfter   time.Duration
	QuotaResetAt time.Time
}

func (e *RateLimitError) Unwrap() error {
	if e != nil {
		switch e.Kind {
		case RequestRate:
			return ErrRateLimited
		case DailyQuota:
			return ErrDailyQuota
		case MonthlyQuota:
			return ErrMonthlyQuota
		}
	}
	return ErrRateLimited
}

func (e *RateLimitError) Error() string { return e.Unwrap().Error() }

func (e *RateLimitError) JobReason() string { return e.Error() }

func (*RateLimitError) Is(target error) bool {
	return target == ErrRateLimited
}
