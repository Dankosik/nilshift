package mail

import (
	"errors"
	netmail "net/mail"
	"time"

	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/service/strict"
)

const EntityRefHeader = "X-Entity-Ref-ID"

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
	return strict.CleanBounded(r.Provider, 64) && strict.CleanBounded(r.MessageID, 256)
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
	ErrRetryable   = reason.ErrRetryable
	ErrPermanent   = reason.ErrPermanent
	ErrRateLimited = reason.ErrRateLimited
)

type RateLimitError struct {
	RetryAfter time.Duration
}

func (*RateLimitError) Error() string { return ErrRateLimited.Error() }

func (*RateLimitError) JobReason() string { return ErrRateLimited.JobReason() }

func (*RateLimitError) Is(target error) bool {
	return target == ErrRateLimited
}
