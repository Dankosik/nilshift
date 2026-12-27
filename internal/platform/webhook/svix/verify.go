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
	ErrConfig  = errors.New("invalid Svix verifier configuration")
	ErrInvalid = errors.New("invalid Svix request")
)

type Identity struct {
	SourceID string
	EventID  string
}

type Verifier struct {
	sourceID string
	keys     []*sdk.Webhook
}

func (Verifier) String() string        { return "[redacted]" }
func (Verifier) GoString() string      { return "svix.Verifier{[redacted]}" }
func (*Verifier) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(sourceID string, secrets ...string) (*Verifier, error) {
	if sourceID == "" || strings.TrimSpace(sourceID) != sourceID || !strict.CleanText(sourceID) || len(secrets) == 0 {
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
