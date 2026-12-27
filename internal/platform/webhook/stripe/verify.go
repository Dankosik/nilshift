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
	"unicode"

	sdk "github.com/stripe/stripe-go/v87"

	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

var (
	ErrConfig       = configerr.New("stripe")
	ErrUntrusted    = errors.New("untrusted Stripe delivery")
	ErrEnvelope     = errors.New("invalid Stripe notification envelope")
	ErrUnsubscribed = errors.New("unsubscribed Stripe event type")
	ErrProjection   = errors.New("unsupported Stripe payment intent projection")
)

type Source struct {
	AccountID string `json:"AccountID" yaml:"AccountID"`
	Scope     string `json:"Scope" yaml:"Scope"`
	LiveMode  bool   `json:"LiveMode" yaml:"LiveMode"`
}

type Config struct {
	Source      Source   `json:"Source" yaml:"Source"`
	SecretFiles []string `json:"SecretFiles" yaml:"SecretFiles"`
}

func (s Source) ID() string {
	mode := "test"
	if s.LiveMode {
		mode = "live"
	}
	return "stripe:" + mode + ":" + s.AccountID + ":" + s.Scope
}

func token(s string) bool {
	return s != "" && strict.CleanText(s) && !strings.ContainsFunc(s, unicode.IsSpace)
}

var (
	accountID       = regexp.MustCompile(`^acct_[a-zA-Z0-9_]+$`)
	paymentIntentID = regexp.MustCompile(`^pi_[a-zA-Z0-9_]+$`)
)

func ValidAccountID(id string) bool { return accountID.MatchString(id) }

func ValidPaymentIntentID(id string) bool {
	return paymentIntentID.MatchString(id) && !strings.Contains(id, "_secret_")
}

type Verifier struct {
	source  Source
	secrets []string
}

func (v *Verifier) Source() Source { return v.source }

func (Verifier) String() string        { return "[redacted]" }
func (Verifier) GoString() string      { return "stripe.Verifier{[redacted]}" }
func (*Verifier) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(cfg Config) (*Verifier, error) {
	if !ValidAccountID(cfg.Source.AccountID) || !token(cfg.Source.Scope) {
		return nil, ErrConfig.Field("Source", configerr.Invalid)
	}
	if len(cfg.SecretFiles) == 0 {
		return nil, ErrConfig.Field("SecretFiles", configerr.Required)
	}
	v := &Verifier{source: cfg.Source}
	for _, path := range cfg.SecretFiles {
		secret, err := secretfile.Read(path)
		if err != nil {
			return nil, ErrConfig.Field("SecretFiles", configerr.FileReason(err, secretfile.ErrInvalid))
		}
		key, ok := strings.CutPrefix(secret, "whsec_")
		if !ok || !token(key) {
			return nil, ErrConfig.Field("SecretFiles", configerr.Invalid)
		}
		v.secrets = append(v.secrets, secret)
	}
	return v, nil
}

type Notice struct {
	Source          Source
	EventID         string
	Type            string
	Created         time.Time
	Version         int
	PaymentIntentID string
}

const ProjectionVersion = 1

const (
	EventProcessing = "v1.payment_intent.processing"
	EventSucceeded  = "v1.payment_intent.succeeded"
)

func SupportsEventType(eventType string) bool {
	return eventType == EventProcessing || eventType == EventSucceeded
}

func (n Notice) Equivalent(other Notice) bool {
	return n.Version == ProjectionVersion && other.Version == ProjectionVersion &&
		n.Source == other.Source && n.EventID == other.EventID && n.Type == other.Type &&
		n.PaymentIntentID == other.PaymentIntentID
}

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
		!token(envelope.ID) || !token(envelope.Type) || envelope.Created.IsZero() || envelope.LiveMode == nil {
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
