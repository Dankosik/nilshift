package identity

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"example.com/backend/internal/platform/service/strict"
)

// SessionCookie is the __Host- prefixed browser session cookie name used by the platform.
const SessionCookie = "__Host-session"

type subjectKey struct{}

// SubjectToken pairs a verified Access claim set with its original bearer token
// for downstream delegation while redacting itself in logs, fmt output, and text marshaling.
type SubjectToken struct {
	access Access
	raw    string
}

// String redacts SubjectToken.
func (SubjectToken) String() string { return "[redacted]" }

// GoString redacts SubjectToken.
func (SubjectToken) GoString() string { return "identity.SubjectToken{[redacted]}" }

// LogValue redacts SubjectToken from structured logs.
func (SubjectToken) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// MarshalText refuses serialization so raw bearer tokens cannot leak into text formats.
func (SubjectToken) MarshalText() ([]byte, error) {
	return nil, errors.New("subject token cannot be marshaled")
}

// Raw returns the original verified bearer JWT string.
func (t SubjectToken) Raw() string { return t.raw }

// Access returns the verified Access claims for this subject token.
func (t SubjectToken) Access() Access { return t.access }

// Context returns a child context carrying t for Caller and SubjectTokenFromContext.
func (t SubjectToken) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, subjectKey{}, t)
}

// VerifySubject verifies raw against profile and wraps both the Access claims
// and raw token in a SubjectToken.
func (t *Trust) VerifySubject(ctx context.Context, raw string, profile Profile) (SubjectToken, error) {
	access, err := t.Access(ctx, raw, profile)
	if err != nil {
		return SubjectToken{}, err
	}
	return SubjectToken{access: access, raw: raw}, nil
}

// Caller extracts the verified Access claims stored in ctx by SubjectToken.Context.
func Caller(ctx context.Context) (Access, bool) {
	subj, ok := SubjectTokenFromContext(ctx)
	return subj.access, ok
}

// SubjectTokenFromContext extracts the verified SubjectToken stored in ctx.
func SubjectTokenFromContext(ctx context.Context) (SubjectToken, bool) {
	subj, ok := ctx.Value(subjectKey{}).(SubjectToken)
	if !ok || subj.raw == "" {
		return SubjectToken{}, false
	}
	return subj, true
}

// BearerStatus classifies the result of parsing Authorization header values.
type BearerStatus uint8

const (
	// BearerMissing indicates no Authorization header value was supplied.
	BearerMissing BearerStatus = iota
	// BearerAmbiguous indicates multiple Authorization headers or a comma-delimited list was supplied.
	BearerAmbiguous
	// BearerInvalid indicates a non-Bearer scheme, empty token, or whitespace inside the token.
	BearerInvalid
	// BearerValid indicates a single syntactically well-formed Bearer token was extracted.
	BearerValid
)

// ParseBearer extracts a single RFC 6750 Bearer token from Authorization header
// values, failing closed on missing, multiple, comma-separated, or whitespace-containing values.
func ParseBearer(values []string) (string, BearerStatus) {
	if len(values) == 0 {
		return "", BearerMissing
	}
	if len(values) != 1 || strings.Contains(values[0], ",") {
		return "", BearerAmbiguous
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	token = strings.TrimLeft(token, " ")
	if !strict.EqualFoldASCII(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t") {
		return "", BearerInvalid
	}
	return token, BearerValid
}
