package mailworker

import (
	"cmp"
	"errors"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/service/strict"
)

// Delivery carries the identity and template metadata loaded from
// app.mail_deliveries for content preparation.
type Delivery struct {
	ID          string
	DeliveryKey string
	SourceKind  string
	SourceID    string
	Template    mail.TemplateRef
}

// Render renders d.Template from templates with data and wraps the result in a
// Ready Prepared outcome for recipient to.
func (d Delivery) Render(templates *mailtemplate.Set, to string, data any) (Prepared, error) {
	rendered, err := templates.Render(d.Template, data)
	if err != nil {
		return Prepared{}, err
	}
	return Ready(to, rendered), nil
}

type preparedKind uint8

const (
	preparedCancel preparedKind = iota + 1
	preparedReady
	preparedRetry
	preparedRenderFailed
)

// Prepared represents the outcome of Source preparation: ready to send (Ready),
// terminal cancellation (Cancel), or deferred retry (Retry). The zero value is
// treated as a retryable error.
type Prepared struct {
	kind               preparedKind
	to                 string
	replyTo            string
	rendered           mailtemplate.Rendered
	cancelReason       string
	retryErr           error
	sourceSendDeadline time.Time
}

// Ready constructs a Prepared outcome ready to transmit rendered to recipient to.
func Ready(to string, rendered mailtemplate.Rendered) Prepared {
	return Prepared{
		kind:     preparedReady,
		to:       to,
		rendered: rendered,
	}
}

// WithReplyTo returns a copy of p with an explicit Reply-To header address.
func (p Prepared) WithReplyTo(replyTo string) Prepared {
	p.replyTo = replyTo
	return p
}

// LimitSendDeadline returns a copy of p whose send deadline is tightened to
// deadline when deadline is non-zero and earlier than any existing limit.
func (p Prepared) LimitSendDeadline(deadline time.Time) Prepared {
	if !deadline.IsZero() && (p.sourceSendDeadline.IsZero() || deadline.Before(p.sourceSendDeadline)) {
		p.sourceSendDeadline = deadline
	}
	return p
}

// Cancel constructs a Prepared outcome that marks the pending delivery
// cancelled with reason and completes the River job.
func Cancel(reason string) Prepared { return Prepared{kind: preparedCancel, cancelReason: reason} }

// Retry constructs a Prepared outcome that records an attempt error and asks
// River to retry; nil err defaults to mail.ErrRetryable.
func Retry(err error) Prepared {
	return Prepared{kind: preparedRetry, retryErr: cmp.Or[error](err, mail.ErrRetryable)}
}

// IsReady reports whether p is ready to send.
func (p Prepared) IsReady() bool { return p.kind == preparedReady }

// Message validates recipient, Reply-To, and rendered content, returning the
// outbound mail.Message for d or ErrRenderFailed.
func (p Prepared) Message(d Delivery) (mail.Message, error) {
	if !strict.ValidBareEmail(p.to) || (p.replyTo != "" && mail.ParseSender(p.replyTo) == nil) {
		return mail.Message{}, ErrRenderFailed
	}
	rendered, err := p.rendered.Normalize()
	if err != nil {
		return mail.Message{}, ErrRenderFailed
	}
	return mail.Message{
		DeliveryID:      d.ID,
		To:              p.to,
		ReplyTo:         p.replyTo,
		Subject:         rendered.Subject,
		Text:            rendered.Text,
		HTML:            rendered.HTML,
		TemplateName:    d.Template.Name,
		TemplateVersion: d.Template.Version,
	}, nil
}

// CancelReason returns the cancellation reason and true if p was created by Cancel.
func (p Prepared) CancelReason() (reason string, ok bool) {
	if p.kind != preparedCancel {
		return "", false
	}
	return p.cancelReason, true
}

// RetryErr returns the retry error if p was created by Retry, or nil otherwise.
func (p Prepared) RetryErr() error {
	if p.kind != preparedRetry {
		return nil
	}
	return p.retryErr
}

func renderFailed() Prepared {
	return Prepared{kind: preparedRenderFailed}
}

func resolvePrepared(p Prepared, err error) (Prepared, error) {
	if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
		return renderFailed(), nil
	}
	if err != nil {
		return Prepared{}, err
	}
	if p.kind == 0 {
		return Prepared{}, mail.ErrRetryable
	}
	return p, nil
}
