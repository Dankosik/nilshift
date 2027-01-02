// Package svix verifies Svix-signed webhook HTTP requests using one or more
// rotating signing secrets while rejecting ambiguous or duplicate headers.
package svix

import (
	"errors"
	"log/slog"
	"net/http"
	"strings"

	sdk "github.com/svix/svix-webhooks/go"

	"example.com/backend/internal/platform/service/strict"
)

var (
	// ErrConfig indicates an invalid source ID or malformed signing secret.
	ErrConfig = errors.New("invalid Svix verifier configuration")
	// ErrInvalid indicates missing, duplicate, conflicting, or unverified Svix signature headers.
	ErrInvalid = errors.New("invalid Svix request")
)

// Identity holds the configured SourceID and verified Svix-Id event identifier.
type Identity struct {
	SourceID string
	EventID  string
}

// Verifier validates Svix webhook signatures against one or more signing
// secrets. Its formatted and logged representations are redacted.
type Verifier struct {
	sourceID string
	keys     []*sdk.Webhook
}

// String redacts Verifier when formatted.
func (Verifier) String() string { return "[redacted]" }

// GoString redacts Verifier in %#v formatting.
func (Verifier) GoString() string { return "svix.Verifier{[redacted]}" }

// LogValue redacts Verifier in structured logs.
func (*Verifier) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New constructs a Verifier for sourceID accepting signatures from any of the
// provided Svix signing secrets (for key rotation).
func New(sourceID string, secrets ...string) (*Verifier, error) {
	if !strict.CleanTrimmed(sourceID) || len(secrets) == 0 {
		return nil, ErrConfig
	}
	v := &Verifier{sourceID: sourceID}
	for _, secret := range secrets {
		verifier, err := sdk.NewWebhook(secret)
		if err != nil || !strict.CleanText(secret) {
			return nil, ErrConfig
		}
		v.keys = append(v.keys, verifier)
	}
	return v, nil
}

// Verify validates that headers contain exactly one non-empty Svix-Id,
// Svix-Timestamp, and Svix-Signature (and no Webhook-* headers), and that the
// signature matches body under at least one configured secret.
func (v *Verifier) Verify(headers http.Header, body []byte) (Identity, error) {
	signed := make(http.Header, 3)
	for name, values := range headers {
		key := http.CanonicalHeaderKey(name)
		switch key {
		case "Webhook-Id", "Webhook-Timestamp", "Webhook-Signature":
			return Identity{}, ErrInvalid
		case "Svix-Id", "Svix-Timestamp", "Svix-Signature":
			if len(values) != 1 || values[0] == "" || signed[key] != nil {
				return Identity{}, ErrInvalid
			}
			signed[key] = values
		}
	}
	id := signed.Get("Svix-Id")
	if v == nil || len(signed) != 3 || strings.ContainsAny(id, ", ") || !strict.CleanText(id) {
		return Identity{}, ErrInvalid
	}
	for _, key := range v.keys {
		if key.Verify(body, signed) == nil {
			return Identity{SourceID: v.sourceID, EventID: id}, nil
		}
	}
	return Identity{}, ErrInvalid
}
