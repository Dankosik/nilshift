// Package resendhook verifies Svix-signed Resend delivery webhooks and computes
// versioned HMAC witnesses for recipients and outbound mail requests without
// storing raw email addresses in webhook projections.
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
	// Sent is the Resend webhook event type for provider-accepted emails.
	Sent = "email.sent"
	// Delivered is the Resend webhook event type for confirmed email deliveries.
	Delivered = "email.delivered"
	// ProjectionVersion is the current schema version of stored Delivery projections.
	ProjectionVersion = 1
)

// SupportsEventType reports whether eventType is Sent or Delivered.
func SupportsEventType(eventType string) bool {
	return eventType == Sent || eventType == Delivered
}

var (
	// ErrEnvelope indicates malformed JSON or a missing/invalid event type field.
	ErrEnvelope = errors.New("invalid Resend event envelope")
	// ErrUnsubscribed indicates a valid Resend webhook whose type is not Sent or Delivered.
	ErrUnsubscribed = errors.New("unsubscribed Resend event type")
	// ErrIncompatible indicates unsupported recipient structure (e.g., multi-recipient, CC/BCC) or invalid delivery_id tag.
	ErrIncompatible = errors.New("unsupported Resend delivery format")
)

// Endpoint verifies Svix signatures and projects Resend email events into
// redacted Delivery notices.
type Endpoint struct {
	verifier   *svix.Verifier
	recipients *Recipients
}

// New constructs an Endpoint using recipient-witness keys r and one or more
// Svix webhook signing secrets.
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

// Notice carries verified Resend webhook envelope fields and its projected
// Delivery. Its logged form is redacted.
type Notice struct {
	SourceID string
	EventID  string
	Type     string
	Delivery Delivery
}

// LogValue redacts Notice in structured logs.
func (Notice) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Delivery is the privacy-preserving Resend event projection containing an HMAC
// recipient Witness instead of the raw email address. Its logged form is
// redacted.
type Delivery struct {
	EmailID    string    `json:"email_id"`
	DeliveryID string    `json:"delivery_id,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
	Recipient  Witness   `json:"recipient"`
}

// LogValue redacts Delivery in structured logs.
func (Delivery) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Verify checks Svix headers against body, validates the event envelope, and
// projects single-recipient email.sent/email.delivered payloads. On
// ErrUnsubscribed or ErrIncompatible, Notice retains SourceID, EventID, and
// Type.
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

// Equivalent reports whether a and b describe the same Resend email ID,
// delivery ID, timestamp, and matching recipient witness.
func (e *Endpoint) Equivalent(a, b Delivery) bool {
	return e != nil && a.EmailID != "" && a.EmailID == b.EmailID && a.DeliveryID == b.DeliveryID &&
		!a.OccurredAt.IsZero() && a.OccurredAt.Equal(b.OccurredAt) && e.recipients.Match(a.Recipient, b.Recipient)
}
