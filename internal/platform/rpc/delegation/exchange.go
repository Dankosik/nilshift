// Package delegation implements RFC 8693 OAuth 2.0 token exchange for outbound
// delegated calls and combined mutual TLS workload + delegated user token
// verification for unary gRPC servers.
package delegation

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/credentials"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

const (
	tokenExchangeGrant       = "urn:ietf:params:oauth:grant-type:token-exchange" //nolint:gosec // G101: RFC 8693 grant-type URN
	accessTokenType          = "urn:ietf:params:oauth:token-type:access_token"   //nolint:gosec // G101: RFC 8693 token-type URN
	maxErrorBodyBytes  int64 = 4 << 10
)

type exchangeOutcome string

const (
	outcomeAccepted       exchangeOutcome = "accepted"
	outcomeRejected       exchangeOutcome = "rejected"
	outcomeTimeout        exchangeOutcome = "timeout"
	outcomeInvalidGrant   exchangeOutcome = "invalid_grant"
	outcomeInvalidReply   exchangeOutcome = "invalid_reply"
	outcomeUnavailable    exchangeOutcome = "unavailable"
	outcomeMissingCaller  exchangeOutcome = "missing_caller"
	outcomeInvalidSubject exchangeOutcome = "invalid_subject"
	outcomeExpiredSubject exchangeOutcome = "expired_subject"
	outcomeScopeDenied    exchangeOutcome = "scope_denied"
)

var (
	// ErrMissingSubject indicates that ctx carries no verified subject token
	// matching the exchanger's issuer.
	ErrMissingSubject = errors.New("missing verified subject token")
	// ErrScopeDenied indicates that the caller's subject token does not grant
	// all requested delegation scopes.
	ErrScopeDenied = errors.New("requested delegation scope denied")
	// ErrExchangeDenied indicates that the authorization server rejected the
	// token exchange request or invalid scopes were requested.
	ErrExchangeDenied = errors.New("token exchange denied")
	// ErrInvalidReply indicates that the token endpoint returned a malformed,
	// oversized, or claim-inconsistent delegated token response.
	ErrInvalidReply = errors.New("invalid token exchange reply")
)

// ExchangerConfig configures an RFC 8693 [Exchanger]. Its formatting and log
// representations are redacted to avoid exposing ClientSecret.
type ExchangerConfig struct {
	// ClientID is the confidential OAuth 2.0 client identifier performing exchange.
	ClientID string
	// ClientSecret authenticates ClientID to the token endpoint via Basic Auth.
	ClientSecret string `json:"-"`
	// Timeout bounds each outbound RFC 8693 token exchange HTTP request.
	Timeout time.Duration
	// MaxBytes caps the token endpoint response body size in bytes.
	MaxBytes int64
	// Name identifies the target service in logs and trace events.
	Name string
	// Audience is the required aud claim of exchanged delegated tokens.
	Audience string
}

// String redacts ExchangerConfig to protect ClientSecret.
func (ExchangerConfig) String() string { return "[redacted]" }

// GoString redacts ExchangerConfig to protect ClientSecret.
func (ExchangerConfig) GoString() string { return "delegation.ExchangerConfig{[redacted]}" }

// LogValue redacts ExchangerConfig to protect ClientSecret.
func (ExchangerConfig) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (cfg ExchangerConfig) validate() (identity.DelegatedProfile, error) {
	if !strict.CleanToken(cfg.ClientID) {
		return identity.DelegatedProfile{}, identity.ErrConfig.Field("ClientID", configerr.Invalid)
	}
	if strings.TrimSpace(cfg.ClientSecret) == "" {
		return identity.DelegatedProfile{}, identity.ErrConfig.Field("ClientSecret", configerr.Required)
	}
	if cfg.Timeout <= 0 {
		return identity.DelegatedProfile{}, identity.ErrConfig.Field("Timeout", configerr.OutOfRange)
	}
	if cfg.MaxBytes <= 0 {
		return identity.DelegatedProfile{}, identity.ErrConfig.Field("MaxBytes", configerr.OutOfRange)
	}
	if !strict.CleanTrimmed(cfg.Name) {
		return identity.DelegatedProfile{}, identity.ErrConfig.Field("Name", configerr.Invalid)
	}
	profile := identity.DelegatedProfile{DelegatorClientID: cfg.ClientID, Audience: cfg.Audience}
	if err := profile.Validate(); err != nil {
		return identity.DelegatedProfile{}, err
	}
	return profile, nil
}

// Credentials carries a verified delegated access token as gRPC per-RPC
// credentials requiring transport security. Formatting, logging, and text
// marshaling are redacted or rejected to prevent leaking the raw token.
type Credentials struct {
	Access identity.Access
	raw    string
}

var _ credentials.PerRPCCredentials = Credentials{}

// String redacts Credentials to protect the raw bearer token.
func (Credentials) String() string { return "[redacted]" }

// GoString redacts Credentials to protect the raw bearer token.
func (Credentials) GoString() string { return "delegation.Credentials{[redacted]}" }

// LogValue redacts Credentials to protect the raw bearer token.
func (Credentials) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// MarshalText always fails so delegated bearer credentials are never
// serialized inadvertently.
func (Credentials) MarshalText() ([]byte, error) {
	return nil, errors.New("delegated credentials cannot be marshaled")
}

// RequireTransportSecurity returns true so gRPC refuses to send delegated
// bearer tokens over plaintext connections.
func (Credentials) RequireTransportSecurity() bool { return true }

// GetRequestMetadata returns the Bearer authorization header for c, or
// [identity.ErrInvalid] if c is uninitialized.
func (c Credentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	if c.raw == "" {
		return nil, identity.ErrInvalid
	}
	return map[string]string{"authorization": "Bearer " + c.raw}, nil
}

// Exchanger exchanges a caller's verified subject token for a downscoped,
// audience-bound delegated access token via RFC 8693 and verifies the returned
// JWT against the trust source.
type Exchanger struct {
	trust               *identity.Trust
	client              *http.Client
	escapedClientID     string
	escapedClientSecret string
	timeout             time.Duration
	maxBytes            int64
	name                string
	profile             identity.DelegatedProfile
	tokenURL            string
}

// String redacts Exchanger to protect stored client credentials.
func (Exchanger) String() string { return "[redacted]" }

// GoString redacts Exchanger to protect stored client credentials.
func (Exchanger) GoString() string { return "delegation.Exchanger{[redacted]}" }

// LogValue redacts Exchanger to protect stored client credentials.
func (*Exchanger) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// NewExchanger validates cfg, resolves the issuer's token endpoint through
// trust, and returns a configured [Exchanger].
func NewExchanger(ctx context.Context, trust *identity.Trust, cfg ExchangerConfig) (*Exchanger, error) {
	if trust.Issuer() == "" {
		return nil, fmt.Errorf("token exchange requires an initialized trust source: %w", configerr.ErrAssembly)
	}
	profile, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	tokenURL, err := trust.TokenEndpoint(ctx)
	if err != nil {
		return nil, err
	}
	return &Exchanger{
		trust:               trust,
		client:              trust.Client(0),
		escapedClientID:     url.QueryEscape(cfg.ClientID),
		escapedClientSecret: url.QueryEscape(cfg.ClientSecret),
		timeout:             cfg.Timeout,
		maxBytes:            cfg.MaxBytes,
		name:                cfg.Name,
		profile:             profile,
		tokenURL:            tokenURL,
	}, nil
}

// Name returns the configured target name, or "" if e is nil.
func (e *Exchanger) Name() string {
	if e == nil {
		return ""
	}
	return e.name
}

// Expired reports whether access has reached or passed its expiration time
// according to the trust source clock, failing closed when e is uninitialized.
func (e *Exchanger) Expired(access identity.Access) bool {
	if e == nil || e.trust == nil {
		return true
	}
	return !access.ExpiresAt.After(e.trust.Now())
}

// Exchange exchanges the verified subject token carried in ctx for a delegated
// access token scoped to scopes. It verifies that the caller holds all
// requested scopes before calling the token endpoint, and verifies that the
// issued token preserves subject and session ID, does not extend expiration
// beyond the subject token, and carries the exact requested scopes.
func (e *Exchanger) Exchange(ctx context.Context, scopes ...string) (Credentials, error) {
	if e == nil || e.trust == nil {
		return Credentials{}, identity.ErrUnavailable
	}
	delegatedScopes, ok := normalizeScopes(scopes)
	if !ok {
		e.recordExchange(ctx, outcomeRejected)
		return Credentials{}, ErrExchangeDenied
	}
	subject, outcome, err := e.authorizeSubject(ctx, delegatedScopes)
	if err != nil {
		e.recordExchange(ctx, outcome)
		return Credentials{}, err
	}

	creds, err := e.exchange(ctx, subject, delegatedScopes)
	if errors.Is(err, context.Canceled) {
		return Credentials{}, context.Canceled
	}
	e.recordExchange(ctx, exchangeOutcomeFor(err))
	return creds, err
}

func exchangeOutcomeFor(err error) exchangeOutcome {
	switch {
	case err == nil:
		return outcomeAccepted
	case errors.Is(err, context.DeadlineExceeded):
		return outcomeTimeout
	case errors.Is(err, identity.ErrInvalid):
		return outcomeInvalidGrant
	case errors.Is(err, ErrExchangeDenied):
		return outcomeRejected
	case errors.Is(err, ErrInvalidReply):
		return outcomeInvalidReply
	default:
		return outcomeUnavailable
	}
}

func (e *Exchanger) exchange(ctx context.Context, subject identity.SubjectToken, scopes []string) (Credentials, error) {
	callCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	stopped := func() error { return exchangeContextErr(ctx, callCtx) }

	rawToken, err := e.requestToken(callCtx, stopped, subject.Raw(), scopes)
	if err != nil {
		return Credentials{}, err
	}
	access, err := e.trust.DelegatedAccess(callCtx, rawToken, e.profile)
	switch {
	case errors.Is(err, context.Canceled):
		return Credentials{}, context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return Credentials{}, context.DeadlineExceeded
	case errors.Is(err, identity.ErrUnavailable):
		identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
		return Credentials{}, identity.ErrUnavailable
	case err != nil || !consistentDelegation(subject.Access(), access, scopes):
		return Credentials{}, ErrInvalidReply
	}
	if err := stopped(); err != nil {
		return Credentials{}, err
	}
	return Credentials{Access: access, raw: rawToken}, nil
}

func (e *Exchanger) authorizeSubject(ctx context.Context, scopes []string) (identity.SubjectToken, exchangeOutcome, error) {
	subject, ok := identity.SubjectTokenFromContext(ctx)
	switch {
	case !ok || subject.Access().Issuer != e.trust.Issuer():
		return identity.SubjectToken{}, outcomeMissingCaller, ErrMissingSubject
	case !strict.CleanToken(subject.Access().SID):
		return identity.SubjectToken{}, outcomeInvalidSubject, identity.ErrInvalid
	case e.Expired(subject.Access()):
		return identity.SubjectToken{}, outcomeExpiredSubject, identity.ErrExpired
	case !subject.Access().HasAllScopes(scopes):
		return identity.SubjectToken{}, outcomeScopeDenied, ErrScopeDenied
	}
	return subject, outcomeAccepted, nil
}

func consistentDelegation(subject, delegated identity.Access, scopes []string) bool {
	return delegated.Subject == subject.Subject &&
		delegated.SID == subject.SID &&
		!delegated.ExpiresAt.After(subject.ExpiresAt) &&
		delegated.HasExactScopes(scopes)
}

// ValidScope reports whether s is a valid delegated operation scope. It
// rejects "openid" and "offline_access" in addition to [identity.ValidScope].
func ValidScope(s string) bool {
	return identity.ValidScope(s) && s != "openid" && s != "offline_access"
}

func normalizeScopes(in []string) ([]string, bool) {
	if len(in) == 0 {
		return nil, false
	}
	scopes := make([]string, 0, len(in))
	for _, s := range in {
		if !ValidScope(s) {
			return nil, false
		}
		if !slices.Contains(scopes, s) {
			scopes = append(scopes, s)
		}
	}
	return scopes, true
}

func (e *Exchanger) newExchangeRequest(ctx context.Context, subjectRaw string, scopes []string) (*http.Request, error) {
	form := url.Values{
		"grant_type":           {tokenExchangeGrant},
		"subject_token":        {subjectRaw},
		"subject_token_type":   {accessTokenType},
		"requested_token_type": {accessTokenType},
		"audience":             {e.profile.Audience},
		"scope":                {strings.Join(scopes, " ")},
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, identity.ErrUnavailable
	}
	httpReq.SetBasicAuth(e.escapedClientID, e.escapedClientSecret)
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	httpReq.Header.Set("Accept", "application/json")
	return httpReq, nil
}

func (e *Exchanger) requestToken(ctx context.Context, stopped func() error, subjectRaw string, scopes []string) (string, error) {
	if err := stopped(); err != nil {
		return "", err
	}
	httpReq, err := e.newExchangeRequest(ctx, subjectRaw, scopes)
	if err != nil {
		return "", err
	}
	resp, err := e.client.Do(httpReq)
	if err == nil {
		defer func() { _ = resp.Body.Close() }()
	}
	if stop := stopped(); stop != nil {
		return "", stop
	}
	if err != nil {
		return "", identity.ErrUnavailable
	}
	body, err := readExchangeBody(resp, e.maxBytes)
	if stop := stopped(); stop != nil {
		return "", stop
	}
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", classifyExchangeStatus(resp.StatusCode, body)
	}
	return parseExchangeReply(body)
}

func readExchangeBody(resp *http.Response, limit int64) ([]byte, error) {
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusBadRequest, http.StatusForbidden:
		limit = min(limit, maxErrorBodyBytes)
	default:
		return nil, identity.ErrUnavailable
	}
	if resp.ContentLength > limit {
		return nil, ErrInvalidReply
	}
	body, err := io.ReadAll(http.MaxBytesReader(nil, resp.Body, limit))
	if _, oversized := errors.AsType[*http.MaxBytesError](err); oversized ||
		(resp.StatusCode != http.StatusOK && errors.Is(err, io.ErrUnexpectedEOF)) {
		return nil, ErrInvalidReply
	}
	if err != nil {
		return nil, identity.ErrUnavailable
	}
	return body, nil
}

func exchangeContextErr(parent, call context.Context) error {
	if err := parent.Err(); err != nil {
		return err
	}
	if deadline, ok := call.Deadline(); ok && time.Until(deadline) <= 0 {
		return context.DeadlineExceeded
	}
	return nil
}

type exchangeResponse struct {
	AccessToken     string `json:"access_token"`
	TokenType       string `json:"token_type"`
	IssuedTokenType string `json:"issued_token_type"`
	RefreshToken    string `json:"refresh_token"`
	IDToken         string `json:"id_token"`
}

func parseExchangeReply(body []byte) (string, error) {
	var parsed exchangeResponse
	if err := json.Unmarshal(body, &parsed); err != nil ||
		!strict.EqualFoldASCII(parsed.TokenType, "Bearer") ||
		parsed.AccessToken == "" ||
		parsed.RefreshToken != "" ||
		parsed.IDToken != "" ||
		parsed.IssuedTokenType != accessTokenType {
		return "", ErrInvalidReply
	}
	return parsed.AccessToken, nil
}

type exchangeError struct {
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

func classifyExchangeStatus(status int, body []byte) error {
	var parsed exchangeError
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.Error == "" {
		return ErrInvalidReply
	}
	switch parsed.Error {
	case "invalid_client", "unauthorized_client", "unsupported_grant_type":
		return identity.ErrUnavailable
	case "invalid_grant":
		if status == http.StatusBadRequest {
			return identity.ErrInvalid
		}
	case "invalid_request":
		if status == http.StatusBadRequest && strict.EqualFoldASCII(parsed.ErrorDescription, "Invalid token") {
			return identity.ErrInvalid
		}
	}
	return ErrExchangeDenied
}

func (e *Exchanger) recordExchange(ctx context.Context, outcome exchangeOutcome) {
	slog.LogAttrs(ctx, slog.LevelInfo, "delegation exchange",
		slog.String("outcome", string(outcome)), slog.String("target", e.name))
	trace.SpanFromContext(ctx).AddEvent("delegation exchange", trace.WithAttributes(
		attribute.String("outcome", string(outcome)), attribute.String("target", e.name)))
}
