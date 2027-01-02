// Package stripe verifies signed Stripe v2 thin-event webhooks and projects
// subscribed payment-intent notifications.
package stripe

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	sdk "github.com/stripe/stripe-go/v87"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/strict"
)

var (
	// ErrConfig categorizes invalid Stripe webhook source or signing-secret file settings.
	ErrConfig = configerr.New("stripe")
	// ErrUntrusted indicates a missing/invalid signature, out-of-tolerance timestamp, livemode mismatch, or unexpected account/context field.
	ErrUntrusted = errors.New("untrusted Stripe delivery")
	// ErrEnvelope indicates malformed JSON or missing required v2.core.event envelope fields.
	ErrEnvelope = errors.New("invalid Stripe notification envelope")
	// ErrUnsubscribed indicates a valid Stripe event whose type is not subscribed.
	ErrUnsubscribed = errors.New("unsubscribed Stripe event type")
	// ErrProjection indicates a subscribed event whose related_object is not a valid payment_intent.
	ErrProjection = errors.New("unsupported Stripe payment intent projection")
)

// Source identifies one Stripe account, scope, and mode (test or live) webhook
// stream.
type Source struct {
	AccountID string `json:"AccountID" yaml:"AccountID"`
	Scope     string `json:"Scope" yaml:"Scope"`
	LiveMode  bool   `json:"LiveMode" yaml:"LiveMode"`
}

// Config configures a Stripe webhook Verifier from a Source and one or more
// whsec_ signing-secret files.
type Config struct {
	Source      Source   `json:"Source" yaml:"Source"`
	SecretFiles []string `json:"SecretFiles" yaml:"SecretFiles"`
}

// ID returns the canonical source identifier "stripe:<test|live>:<account>:<scope>".
func (s Source) ID() string {
	mode := "test"
	if s.LiveMode {
		mode = "live"
	}
	return "stripe:" + mode + ":" + s.AccountID + ":" + s.Scope
}

var (
	accountID       = regexp.MustCompile(`^acct_[a-zA-Z0-9_]+$`)
	paymentIntentID = regexp.MustCompile(`^pi_[a-zA-Z0-9_]+$`)
)

// ValidAccountID reports whether id matches Stripe's acct_ identifier format.
func ValidAccountID(id string) bool { return accountID.MatchString(id) }

// ValidPaymentIntentID reports whether id is a Stripe pi_ identifier and not a
// client secret containing "_secret_".
func ValidPaymentIntentID(id string) bool {
	return paymentIntentID.MatchString(id) && !strings.Contains(id, "_secret_")
}

// Verifier validates Stripe-Signature headers and decodes v2.core.event
// payloads for one Source. Its formatted and logged representations are
// redacted.
type Verifier struct {
	source  Source
	secrets []string
}

// Source returns the Source configured on v.
func (v *Verifier) Source() Source { return v.source }

// String redacts Verifier when formatted.
func (Verifier) String() string { return "[redacted]" }

// GoString redacts Verifier in %#v formatting.
func (Verifier) GoString() string { return "stripe.Verifier{[redacted]}" }

// LogValue redacts Verifier in structured logs.
func (*Verifier) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New validates cfg, reads all whsec_-prefixed signing secrets from
// cfg.SecretFiles, and returns a Verifier.
func New(cfg Config) (*Verifier, error) {
	if !ValidAccountID(cfg.Source.AccountID) || !strict.CleanToken(cfg.Source.Scope) {
		return nil, ErrConfig.Field("Source", configerr.Invalid)
	}
	if len(cfg.SecretFiles) == 0 {
		return nil, ErrConfig.Field("SecretFiles", configerr.Required)
	}
	v := &Verifier{source: cfg.Source}
	for _, path := range cfg.SecretFiles {
		secret, err := secretfile.Read(path)
		if err != nil {
			return nil, ErrConfig.File("SecretFiles", err, secretfile.ErrInvalid)
		}
		key, ok := strings.CutPrefix(secret, "whsec_")
		if !ok || !strict.CleanToken(key) {
			return nil, ErrConfig.Field("SecretFiles", configerr.Invalid)
		}
		v.secrets = append(v.secrets, secret)
	}
	return v, nil
}

// Notice is a verified Stripe v2 thin-event payment-intent notification.
type Notice struct {
	Source          Source
	EventID         string
	Type            string
	Created         time.Time
	Version         int
	PaymentIntentID string
}

// ProjectionVersion is the current schema version of Stripe Notice projections.
const ProjectionVersion = 1

const (
	// EventProcessing is the Stripe v2 event type for payment intents entering processing.
	EventProcessing = "v1.payment_intent.processing"
	// EventSucceeded is the Stripe v2 event type for succeeded payment intents.
	EventSucceeded = "v1.payment_intent.succeeded"
)

// SupportsEventType reports whether eventType is subscribed by this verifier.
func SupportsEventType(eventType string) bool {
	return eventType == EventProcessing || eventType == EventSucceeded
}

// Equivalent reports whether n and other have ProjectionVersion and identical
// source, event ID, type, and payment intent ID.
func (n Notice) Equivalent(other Notice) bool {
	return n.Version == ProjectionVersion && other.Version == ProjectionVersion &&
		n.Source == other.Source && n.EventID == other.EventID && n.Type == other.Type &&
		n.PaymentIntentID == other.PaymentIntentID
}

// Verify checks the single Stripe-Signature header (rejecting duplicate or
// future-dated timestamps), verifies the HMAC signature against any configured
// secret, validates v2.core.event livemode and envelope fields, and projects
// related_object. On ErrUnsubscribed or ErrProjection, Notice still carries
// the verified Source, EventID, Type, and Created fields.
func (v *Verifier) Verify(header http.Header, body []byte) (Notice, error) {
	values := header.Values("Stripe-Signature")
	if len(values) != 1 || !validTimestamp(values[0]) {
		return Notice{}, ErrUntrusted
	}
	for _, key := range v.secrets {
		if sdk.ValidatePayload(body, values[0], key) == nil {
			return v.source.decode(body)
		}
	}
	return Notice{}, ErrUntrusted
}

func validTimestamp(signature string) bool {
	found := false
	for part := range strings.SplitSeq(signature, ",") {
		key, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		if key != "t" {
			continue
		}
		seconds, err := strconv.ParseInt(value, 10, 64)
		if found || err != nil || seconds > time.Now().Add(sdk.WebhookDefaultTolerance).Unix() {
			return false
		}
		found = true
	}
	return found
}

func (s Source) decode(body []byte) (Notice, error) {
	var envelope struct {
		ID       string         `json:"id"`
		Object   string         `json:"object"`
		Type     string         `json:"type"`
		Created  time.Time      `json:"created"`
		LiveMode *bool          `json:"livemode"`
		Context  *string        `json:"context"`
		Account  *string        `json:"account"`
		Related  jsontext.Value `json:"related_object"`
	}
	if json.Unmarshal(body, &envelope) != nil || envelope.Object != "v2.core.event" ||
		!strict.CleanToken(envelope.ID) || !strict.CleanToken(envelope.Type) || envelope.Created.IsZero() || envelope.LiveMode == nil {
		return Notice{}, ErrEnvelope
	}
	if *envelope.LiveMode != s.LiveMode || envelope.Context != nil || envelope.Account != nil {
		return Notice{}, ErrUntrusted
	}
	n := Notice{Source: s, EventID: envelope.ID, Type: envelope.Type, Created: envelope.Created.UTC()}
	if !SupportsEventType(n.Type) {
		return n, ErrUnsubscribed
	}
	var related struct {
		ID   string `json:"id"`
		Type string `json:"type"`
	}
	if json.Unmarshal(envelope.Related, &related) != nil || related.Type != "payment_intent" || !ValidPaymentIntentID(related.ID) {
		return n, ErrProjection
	}
	n.PaymentIntentID = related.ID
	n.Version = ProjectionVersion
	return n, nil
}
