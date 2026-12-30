package resendhook

import (
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/webhook/svix"
)

const (
	Sent              = "email.sent"
	Delivered         = "email.delivered"
	ProjectionVersion = 1
)

func SupportsEventType(eventType string) bool {
	return eventType == Sent || eventType == Delivered
}

var (
	ErrEnvelope     = errors.New("invalid Resend event envelope")
	ErrUnsubscribed = errors.New("unsubscribed Resend event type")
	ErrIncompatible = errors.New("unsupported Resend delivery format")
)

type Endpoint struct {
	verifier   *svix.Verifier
	recipients *Recipients
}

func New(r *Recipients, secrets ...string) (*Endpoint, error) {
	if r == nil || len(r.keys) == 0 {
		return nil, ErrRecipients
	}
	v, err := svix.New(r.SourceID(), secrets...)
	if err != nil {
		return nil, err
	}
	return &Endpoint{verifier: v, recipients: r}, nil
}

type Notice struct {
	SourceID string
	EventID  string
	Type     string
	Delivery Delivery
}

func (Notice) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Delivery struct {
	EmailID    string    `json:"email_id"`
	DeliveryID string    `json:"delivery_id,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
	Recipient  Witness   `json:"recipient"`
}

func (Delivery) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (e *Endpoint) Verify(headers http.Header, body []byte) (Notice, error) {
	if e == nil {
		return Notice{}, svix.ErrInvalid
	}
	id, err := e.verifier.Verify(headers, body)
	if err != nil {
		return Notice{}, err
	}
	var envelope struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(body, &envelope) != nil || !strict.CleanTrimmed(envelope.Type) {
		return Notice{}, ErrEnvelope
	}
	n := Notice{SourceID: id.SourceID, EventID: id.EventID, Type: envelope.Type}
	if !SupportsEventType(n.Type) {
		return n, ErrUnsubscribed
	}
	n.Delivery, err = e.recipients.delivery(body)
	return n, err
}

func (r *Recipients) delivery(body []byte) (Delivery, error) {
	var event struct {
		CreatedAt time.Time `json:"created_at"`
		Data      struct {
			EmailID string            `json:"email_id"`
			To      []string          `json:"to"`
			CC      []string          `json:"cc"`
			BCC     []string          `json:"bcc"`
			Tags    map[string]string `json:"tags"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &event) != nil || event.CreatedAt.IsZero() {
		return Delivery{}, ErrIncompatible
	}
	data := event.Data
	if !mail.ValidResendEmailID(data.EmailID) || len(data.To) != 1 || len(data.CC) != 0 || len(data.BCC) != 0 {
		return Delivery{}, ErrIncompatible
	}
	tag, present := data.Tags[mail.DeliveryIDTag]
	if present && !strict.ValidUUID(tag) {
		return Delivery{}, ErrIncompatible
	}
	w, err := r.Witness(data.To[0])
	if err != nil {
		return Delivery{}, ErrIncompatible
	}
	return Delivery{EmailID: data.EmailID, DeliveryID: tag, OccurredAt: event.CreatedAt.UTC(), Recipient: w}, nil
}

func (e *Endpoint) Equivalent(a, b Delivery) bool {
	return e != nil && a.EmailID != "" && a.EmailID == b.EmailID && a.DeliveryID == b.DeliveryID &&
		!a.OccurredAt.IsZero() && a.OccurredAt.Equal(b.OccurredAt) && e.recipients.Match(a.Recipient, b.Recipient)
}
