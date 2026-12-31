package identity

import (
	"context"
	"errors"
	"log/slog"
	"strings"
)

const SessionCookie = "__Host-session"

type subjectKey struct{}

type SubjectToken struct {
	access Access
	raw    string
}

func (SubjectToken) String() string { return "[redacted]" }

func (SubjectToken) GoString() string { return "identity.SubjectToken{[redacted]}" }

func (SubjectToken) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (SubjectToken) MarshalText() ([]byte, error) {
	return nil, errors.New("subject token cannot be marshaled")
}

func (t SubjectToken) Raw() string { return t.raw }

func (t SubjectToken) Access() Access { return t.access }

func (t SubjectToken) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, subjectKey{}, t)
}

func (t *Trust) VerifySubject(ctx context.Context, raw string, profile Profile) (SubjectToken, error) {
	access, err := t.Access(ctx, raw, profile)
	if err != nil {
		return SubjectToken{}, err
	}
	return SubjectToken{access: access, raw: raw}, nil
}

func Caller(ctx context.Context) (Access, bool) {
	subj, ok := SubjectTokenFromContext(ctx)
	return subj.access, ok
}

func SubjectTokenFromContext(ctx context.Context) (SubjectToken, bool) {
	subj, ok := ctx.Value(subjectKey{}).(SubjectToken)
	return subj, ok && subj.raw != ""
}

type BearerStatus uint8

const (
	BearerMissing BearerStatus = iota
	BearerAmbiguous
	BearerInvalid
	BearerValid
)

func ParseBearer(values []string) (string, BearerStatus) {
	if len(values) == 0 {
		return "", BearerMissing
	}
	if len(values) != 1 || strings.Contains(values[0], ",") {
		return "", BearerAmbiguous
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	token = strings.TrimLeft(token, " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t") {
		return "", BearerInvalid
	}
	return token, BearerValid
}
