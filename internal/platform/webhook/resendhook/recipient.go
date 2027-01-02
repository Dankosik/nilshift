package resendhook

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"log/slog"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/strict"
)

// ErrRecipients indicates an invalid source ID, short/empty HMAC key, or invalid email address.
var ErrRecipients = errors.New("invalid Resend recipient configuration or address")

// Witness maps key version names to HMAC-SHA256 digests used to compare
// recipients and requests without persisting raw email addresses. Its formatted
// and logged forms are redacted.
type Witness map[string][]byte

// String redacts Witness when formatted.
func (Witness) String() string { return "[redacted]" }

// GoString redacts Witness in %#v formatting.
func (Witness) GoString() string { return "resendhook.Witness{[redacted]}" }

// LogValue redacts Witness in structured logs.
func (Witness) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Recipients computes and matches versioned HMAC-SHA256 witnesses for one
// webhook source. Its zero value and nil pointer fail closed, and its formatted
// and logged representations are redacted.
type Recipients struct {
	sourceID string
	keys     map[string][]byte
}

// String redacts Recipients when formatted.
func (Recipients) String() string { return "[redacted]" }

// GoString redacts Recipients in %#v formatting.
func (Recipients) GoString() string { return "resendhook.Recipients{[redacted]}" }

// LogValue redacts Recipients in structured logs.
func (*Recipients) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// NewRecipients validates sourceID and keys (requiring non-empty map and at
// least 32 bytes per key), cloning key material defensively.
func NewRecipients(sourceID string, keys map[string][]byte) (*Recipients, error) {
	if !strict.CleanTrimmed(sourceID) || len(keys) == 0 {
		return nil, ErrRecipients
	}
	cloned := make(map[string][]byte, len(keys))
	for version, key := range keys {
		if !strict.CleanTrimmed(version) || len(key) < sha256.Size {
			return nil, ErrRecipients
		}
		cloned[version] = bytes.Clone(key)
	}
	return &Recipients{sourceID: sourceID, keys: cloned}, nil
}

// SourceID returns the configured source identifier, or empty if r is nil.
func (r *Recipients) SourceID() string {
	if r == nil {
		return ""
	}
	return r.sourceID
}

// Witness computes a versioned HMAC-SHA256 witness for bare email address.
func (r *Recipients) Witness(address string) (Witness, error) {
	if r == nil || len(r.keys) == 0 || !strict.ValidBareEmail(address) {
		return nil, ErrRecipients
	}
	return r.sign(address), nil
}

type requestV1 struct {
	DeliveryID      string `json:"DeliveryID"`
	From            string `json:"From"`
	ReplyTo         string `json:"ReplyTo"`
	To              string `json:"To"`
	Subject         string `json:"Subject"`
	Text            string `json:"Text"`
	HTML            string `json:"HTML"`
	TemplateName    string `json:"TemplateName"`
	TemplateVersion int64  `json:"TemplateVersion"`
}

// RequestWitness computes a versioned HMAC-SHA256 witness over the canonical
// JSON encoding of msg to detect request mutations across retry attempts.
func (r *Recipients) RequestWitness(msg mail.Message) (Witness, error) {
	if r == nil || len(r.keys) == 0 {
		return nil, ErrRecipients
	}
	data, err := json.Marshal(requestV1(msg))
	if err != nil {
		return nil, ErrRecipients
	}
	return r.sign("request-v1\x00" + string(data)), nil
}

func (r *Recipients) sign(value string) Witness {
	w := make(Witness, len(r.keys))
	for version, key := range r.keys {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(r.sourceID + "\x00" + version + "\x00" + value))
		w[version] = mac.Sum(nil)
	}
	return w
}

// Match performs constant-time comparison across every configured key version
// present in both a and b. It returns true only when at least one common
// version exists and every common version matches.
func (r *Recipients) Match(a, b Witness) bool {
	if r == nil || len(r.keys) == 0 {
		return false
	}
	matched := false
	for version := range r.keys {
		x, xok := a[version]
		y, yok := b[version]
		if !xok || !yok {
			continue
		}
		if len(x) != sha256.Size || !hmac.Equal(x, y) {
			return false
		}
		matched = true
	}
	return matched
}
