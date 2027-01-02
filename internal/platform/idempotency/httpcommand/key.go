// Package httpcommand implements fail-closed HTTP edge helpers for keyed
// idempotent commands without requiring PostgreSQL. Requests are validated in
// strict order: actor authentication, Idempotency-Key and empty-query checks,
// strict body decode or empty-body verification, then command execution.
package httpcommand

import (
	"errors"
	"net/http"
	"strings"
	"uuid"

	"example.com/backend/internal/platform/service/strict"
)

// ErrKey reports a missing, duplicate, unquoted, malformed, or nil Idempotency-Key header.
var ErrKey = errors.New("expected a single quoted nonzero UUID")

// Key parses a single Idempotency-Key header formatted as an RFC 8941 quoted
// canonical 36-character nonzero UUID (for example,
// "550e8400-e29b-41d4-a716-446655440000") and returns its normalized UUID string.
func Key(header http.Header) (string, error) {
	values := header.Values("Idempotency-Key")
	if len(values) != 1 {
		return "", ErrKey
	}
	raw, hasPrefix := strings.CutPrefix(values[0], `"`)
	raw, hasSuffix := strings.CutSuffix(raw, `"`)
	if !hasPrefix || !hasSuffix || len(raw) != strict.CanonicalUUIDLen {
		return "", ErrKey
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() {
		return "", ErrKey
	}
	return id.String(), nil
}
