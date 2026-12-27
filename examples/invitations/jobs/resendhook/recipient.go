package resendhook

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"log/slog"
	"strings"

	"example.com/backend/internal/platform/service/strict"
)

var ErrRecipients = errors.New("invalid Resend recipient configuration or address")

type Witness map[string][]byte

func (Witness) String() string       { return "[redacted]" }
func (Witness) GoString() string     { return "resendhook.Witness{[redacted]}" }
func (Witness) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Recipients struct {
	sourceID string
	keys     map[string][]byte
}

func (Recipients) String() string        { return "[redacted]" }
func (Recipients) GoString() string      { return "resendhook.Recipients{[redacted]}" }
func (*Recipients) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func NewRecipients(sourceID string, keys map[string][]byte) (*Recipients, error) {
	if !validID(sourceID) || len(keys) == 0 {
		return nil, ErrRecipients
	}
	r := &Recipients{sourceID: sourceID, keys: make(map[string][]byte, len(keys))}
	for version, key := range keys {
		if !validID(version) || len(key) < sha256.Size {
			return nil, ErrRecipients
		}
		r.keys[version] = bytes.Clone(key)
	}
	return r, nil
}

func validID(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && strict.CleanText(s)
}

func (r *Recipients) SourceID() string { return r.sourceID }

func (r *Recipients) Witness(address string) (Witness, error) {
	if r == nil || len(r.keys) == 0 || !strict.ValidBareEmail(address) {
		return nil, ErrRecipients
	}
	w := make(Witness, len(r.keys))
	for version, key := range r.keys {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(r.sourceID + "\x00" + version + "\x00" + address))
		w[version] = mac.Sum(nil)
	}
	return w, nil
}

func (r *Recipients) Match(a, b Witness) bool {
	if r == nil {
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
