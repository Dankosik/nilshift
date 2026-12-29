package mailworker

import (
	"cmp"
	"errors"
	"time"

	"example.com/backend/internal/platform/mail"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	"example.com/backend/internal/platform/service/strict"
)

type Delivery struct {
	ID          string
	DeliveryKey string
	SourceKind  string
	SourceID    string
	Template    mail.TemplateRef
}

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

type Prepared struct {
	kind               preparedKind
	to                 string
	replyTo            string
	rendered           mailtemplate.Rendered
	cancelReason       string
	retryErr           error
	sourceSendDeadline time.Time
}

func Ready(to string, rendered mailtemplate.Rendered) Prepared {
	return Prepared{
		kind:     preparedReady,
		to:       to,
		rendered: rendered,
	}
}

func (p Prepared) WithReplyTo(replyTo string) Prepared {
	p.replyTo = replyTo
	return p
}

func (p Prepared) LimitSendDeadline(deadline time.Time) Prepared {
	if !deadline.IsZero() && (p.sourceSendDeadline.IsZero() || deadline.Before(p.sourceSendDeadline)) {
		p.sourceSendDeadline = deadline
	}
	return p
}

func Cancel(reason string) Prepared { return Prepared{kind: preparedCancel, cancelReason: reason} }

func Retry(err error) Prepared {
	return Prepared{kind: preparedRetry, retryErr: cmp.Or[error](err, mail.ErrRetryable)}
}

func (p Prepared) IsReady() bool { return p.kind == preparedReady }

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

func (p Prepared) CancelReason() (reason string, ok bool) {
	if p.kind != preparedCancel {
		return "", false
	}
	return p.cancelReason, true
}

func (p Prepared) RetryErr() error {
	if p.kind != preparedRetry {
		return nil
	}
	return p.retryErr
}

func resolvePrepared(p Prepared, err error) (Prepared, error) {
	if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
		return Prepared{kind: preparedRenderFailed}, nil
	}
	if err != nil {
		return Prepared{}, err
	}
	if p.kind == 0 {
		return Prepared{}, mail.ErrRetryable
	}
	return p, nil
}
