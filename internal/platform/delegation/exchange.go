package delegation

import (
	"context"
	jsonv2 "encoding/json/v2"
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

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	tokenExchangeGrant = "urn:ietf:params:oauth:grant-type:token-exchange" //nolint:gosec // G101: RFC 8693 grant-type URN
	accessTokenType    = "urn:ietf:params:oauth:token-type:access_token"   //nolint:gosec // G101: RFC 8693 token-type URN
)

var (
	ErrMissingSubject = errors.New("missing verified subject token")
	ErrScopeDenied    = errors.New("requested delegation scope denied")
	ErrExchangeDenied = errors.New("token exchange denied")
	ErrInvalidReply   = errors.New("invalid token exchange reply")
)

type ExchangerConfig struct {
	ClientID     string
	ClientSecret string
	Timeout      time.Duration
	MaxBytes     int64
	Name         string
	Audience     string
}

func (ExchangerConfig) String() string       { return "[redacted]" }
func (ExchangerConfig) GoString() string     { return "delegation.ExchangerConfig{[redacted]}" }
func (ExchangerConfig) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Credentials struct {
	Access identity.Access
	raw    string
}

var _ credentials.PerRPCCredentials = Credentials{}

func (Credentials) String() string       { return "[redacted]" }
func (Credentials) GoString() string     { return "delegation.Credentials{[redacted]}" }
func (Credentials) LogValue() slog.Value { return slog.StringValue("[redacted]") }
func (Credentials) MarshalText() ([]byte, error) {
	return nil, errors.New("delegated credentials cannot be marshaled")
}
func (Credentials) RequireTransportSecurity() bool { return true }

func (c Credentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	if c.raw == "" {
		return nil, identity.ErrInvalid
	}
	return map[string]string{"authorization": "Bearer " + c.raw}, nil
}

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

func (Exchanger) String() string        { return "[redacted]" }
func (Exchanger) GoString() string      { return "delegation.Exchanger{[redacted]}" }
func (*Exchanger) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func NewExchanger(ctx context.Context, trust *identity.Trust, cfg ExchangerConfig) (*Exchanger, error) {
	if trust == nil || trust.Issuer() == "" {
		return nil, fmt.Errorf("token exchange requires an initialized trust source: %w", configerr.ErrAssembly)
	}
	if !identity.ValidStrictName(cfg.ClientID) {
		return nil, identity.ErrConfig.Field("ClientID", configerr.Invalid)
	}
	if strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, identity.ErrConfig.Field("ClientSecret", configerr.Required)
	}
	if cfg.Timeout <= 0 {
		return nil, identity.ErrConfig.Field("Timeout", configerr.OutOfRange)
	}
	if cfg.MaxBytes <= 0 {
		return nil, identity.ErrConfig.Field("MaxBytes", configerr.OutOfRange)
	}
	if cfg.Name == "" || strings.TrimSpace(cfg.Name) != cfg.Name {
		return nil, identity.ErrConfig.Field("Name", configerr.Invalid)
	}
	profile := identity.DelegatedProfile{DelegatorClientID: cfg.ClientID, Audience: cfg.Audience}
	if err := profile.Validate(); err != nil {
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

func (e *Exchanger) Name() string {
	if e == nil {
		return ""
	}
	return e.name
}

func (e *Exchanger) Expired(access identity.Access) bool {
	return !access.ExpiresAt.After(e.trust.Now())
}

type exchangeResponse struct {
	AccessToken     string `json:"access_token"`
	TokenType       string `json:"token_type"`
	IssuedTokenType string `json:"issued_token_type"`
	RefreshToken    string `json:"refresh_token"`
	IDToken         string `json:"id_token"`
}

type exchangeError struct {
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

func (e *Exchanger) Exchange(ctx context.Context, scopes ...string) (Credentials, error) {
	if e == nil || e.trust == nil || e.client == nil {
		return Credentials{}, identity.ErrUnavailable
	}
	delegatedScopes, ok := normalizeScopes(scopes)
	if !ok {
		e.recordExchange(ctx, "rejected")
		return Credentials{}, ErrExchangeDenied
	}
	subj, ok := identity.SubjectTokenFromContext(ctx)
	if !ok || subj.Access.Issuer != e.trust.Issuer() {
		e.recordExchange(ctx, "missing_caller")
		return Credentials{}, ErrMissingSubject
	}
	if !identity.ValidStrictName(subj.Access.SID) {
		e.recordExchange(ctx, "invalid_subject")
		return Credentials{}, identity.ErrInvalid
	}
	if e.Expired(subj.Access) {
		e.recordExchange(ctx, "expired_subject")
		return Credentials{}, identity.ErrExpired
	}
	if !subj.Access.HasAllScopes(delegatedScopes) {
		e.recordExchange(ctx, "scope_denied")
		return Credentials{}, ErrScopeDenied
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			e.recordExchange(ctx, "timeout")
		}
		return Credentials{}, err
	}

	callCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	rawToken, err := e.requestExchange(ctx, callCtx, subj.Raw(), delegatedScopes)
	if err != nil {
		return Credentials{}, err
	}

	access, err := e.trust.DelegatedAccess(callCtx, rawToken, e.profile)
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled) && ctx.Err() != nil:
			return Credentials{}, context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			e.recordExchange(ctx, "timeout")
			return Credentials{}, context.DeadlineExceeded
		case errors.Is(err, identity.ErrUnavailable):
			identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
			e.recordExchange(ctx, "unavailable")
			return Credentials{}, identity.ErrUnavailable
		default:
			e.recordExchange(ctx, "invalid_reply")
			return Credentials{}, ErrInvalidReply
		}
	}
	if !consistentDelegation(subj.Access, access, delegatedScopes) {
		e.recordExchange(ctx, "invalid_reply")
		return Credentials{}, ErrInvalidReply
	}
	if ctx.Err() != nil || callCtx.Err() != nil {
		return Credentials{}, e.transportError(ctx, callCtx)
	}
	e.recordExchange(ctx, "accepted")
	return Credentials{Access: access, raw: rawToken}, nil
}

func (e *Exchanger) requestExchange(ctx, callCtx context.Context, subjectRaw string, delegatedScopes []string) (string, error) {
	form := url.Values{
		"grant_type":           {tokenExchangeGrant},
		"subject_token":        {subjectRaw},
		"subject_token_type":   {accessTokenType},
		"requested_token_type": {accessTokenType},
		"audience":             {e.profile.Audience},
		"scope":                {strings.Join(delegatedScopes, " ")},
	}

	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, e.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		e.recordExchange(ctx, "unavailable")
		return "", identity.ErrUnavailable
	}
	httpReq.SetBasicAuth(e.escapedClientID, e.escapedClientSecret)
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := e.client.Do(httpReq)
	if err != nil {
		return "", e.transportError(ctx, callCtx)
	}
	defer func() { _ = resp.Body.Close() }()
	if ctx.Err() != nil || callCtx.Err() != nil {
		return "", e.transportError(ctx, callCtx)
	}
	status := resp.StatusCode
	limit := e.maxBytes
	switch status {
	case http.StatusOK:
	case http.StatusBadRequest, http.StatusForbidden:
		limit = min(limit, 4<<10)
	default:
		e.recordExchange(ctx, "unavailable")
		return "", identity.ErrUnavailable
	}
	if resp.ContentLength > limit {
		e.recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	body, err := io.ReadAll(http.MaxBytesReader(nil, resp.Body, limit))
	if ctx.Err() != nil || callCtx.Err() != nil {
		return "", e.transportError(ctx, callCtx)
	}
	if _, oversized := errors.AsType[*http.MaxBytesError](err); oversized ||
		(status != http.StatusOK && errors.Is(err, io.ErrUnexpectedEOF)) {
		e.recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	if err != nil {
		return "", e.transportError(ctx, callCtx)
	}
	if status != http.StatusOK {
		outcome, err := classifyExchangeStatus(status, body)
		e.recordExchange(ctx, outcome)
		return "", err
	}
	rawToken, ok := parseExchangeReply(body)
	if !ok {
		e.recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	return rawToken, nil
}

func parseExchangeReply(body []byte) (string, bool) {
	var parsed exchangeResponse
	if err := jsonv2.Unmarshal(body, &parsed); err != nil ||
		!strings.EqualFold(parsed.TokenType, "Bearer") ||
		parsed.AccessToken == "" ||
		parsed.RefreshToken != "" ||
		parsed.IDToken != "" ||
		parsed.IssuedTokenType != accessTokenType {
		return "", false
	}
	return parsed.AccessToken, true
}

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

func consistentDelegation(subject, delegated identity.Access, delegatedScopes []string) bool {
	if delegated.Subject != subject.Subject ||
		delegated.SID != subject.SID ||
		delegated.ExpiresAt.After(subject.ExpiresAt) {
		return false
	}
	return delegated.HasExactScopes(delegatedScopes)
}

func (e *Exchanger) transportError(parent, call context.Context) error {
	if errors.Is(parent.Err(), context.Canceled) {
		return context.Canceled
	}
	if errors.Is(parent.Err(), context.DeadlineExceeded) || errors.Is(call.Err(), context.DeadlineExceeded) {
		e.recordExchange(parent, "timeout")
		return context.DeadlineExceeded
	}
	e.recordExchange(parent, "unavailable")
	return identity.ErrUnavailable
}

func classifyExchangeStatus(status int, body []byte) (string, error) {
	var parsed exchangeError
	if err := jsonv2.Unmarshal(body, &parsed); err != nil || parsed.Error == "" {
		return "invalid_reply", ErrInvalidReply
	}
	switch parsed.Error {
	case "invalid_client", "unauthorized_client", "unsupported_grant_type":
		return "unavailable", identity.ErrUnavailable
	}
	if status == http.StatusBadRequest && (parsed.Error == "invalid_grant" ||
		(parsed.Error == "invalid_request" && strings.EqualFold(parsed.ErrorDescription, "Invalid token"))) {
		return "invalid_grant", identity.ErrInvalid
	}
	return "rejected", ErrExchangeDenied
}

func (e *Exchanger) recordExchange(ctx context.Context, outcome string) {
	name := e.name
	slog.LogAttrs(ctx, slog.LevelInfo, "delegation exchange", slog.String("outcome", outcome), slog.String("target", name))
	trace.SpanFromContext(ctx).AddEvent("delegation exchange", trace.WithAttributes(
		attribute.String("outcome", outcome), attribute.String("target", name)))
}
