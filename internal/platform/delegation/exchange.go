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

type Target struct {
	Audience      string
	AudienceScope string
}

type frozenTarget struct {
	name          string
	profile       identity.DelegatedProfile
	audienceScope string
}

type ExchangerConfig struct {
	ClientID     string
	ClientSecret string
	Timeout      time.Duration
	MaxBytes     int64
	Targets      map[string]Target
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
	targets             map[string]frozenTarget
}

func (Exchanger) String() string        { return "[redacted]" }
func (Exchanger) GoString() string      { return "delegation.Exchanger{[redacted]}" }
func (*Exchanger) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func NewExchanger(trust *identity.Trust, cfg ExchangerConfig) (*Exchanger, error) {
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
	if len(cfg.Targets) == 0 {
		return nil, identity.ErrConfig.Field("Targets", configerr.Required)
	}
	targets := make(map[string]frozenTarget, len(cfg.Targets))
	for name, target := range cfg.Targets {
		if strings.TrimSpace(name) == "" || strings.TrimSpace(name) != name {
			return nil, identity.ErrConfig.Field("Targets", configerr.Invalid)
		}
		profile := identity.DelegatedProfile{DelegatorClientID: cfg.ClientID, Audience: target.Audience}
		if err := profile.Validate(); err != nil {
			return nil, err
		}
		if target.AudienceScope != "" && !validDelegationScope(target.AudienceScope) {
			return nil, identity.ErrConfig.Field("AudienceScope", configerr.Invalid)
		}
		targets[name] = frozenTarget{name: name, profile: profile, audienceScope: target.AudienceScope}
	}
	client := trust.Client(0)
	return &Exchanger{
		trust:               trust,
		client:              client,
		escapedClientID:     url.QueryEscape(cfg.ClientID),
		escapedClientSecret: url.QueryEscape(cfg.ClientSecret),
		timeout:             cfg.Timeout,
		maxBytes:            cfg.MaxBytes,
		targets:             targets,
	}, nil
}

func (e *Exchanger) HasTarget(name string) bool {
	if e == nil {
		return false
	}
	_, ok := e.targets[name]
	return ok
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

func (e *Exchanger) Exchange(ctx context.Context, targetName string, scopes ...string) (Credentials, error) {
	if e == nil || e.trust == nil || e.client == nil {
		return Credentials{}, identity.ErrUnavailable
	}
	target, ok := e.targets[targetName]
	if !ok {
		target.recordExchange(ctx, "rejected")
		return Credentials{}, ErrExchangeDenied
	}
	delegatedScopes, ok := normalizeScopes(scopes)
	if !ok {
		target.recordExchange(ctx, "rejected")
		return Credentials{}, ErrExchangeDenied
	}
	subj, ok := identity.SubjectTokenFromContext(ctx)
	if !ok || subj.Access.Issuer != e.trust.Issuer() {
		target.recordExchange(ctx, "missing_caller")
		return Credentials{}, ErrMissingSubject
	}
	if !identity.ValidStrictName(subj.Access.SID) {
		target.recordExchange(ctx, "invalid_subject")
		return Credentials{}, identity.ErrInvalid
	}
	if e.Expired(subj.Access) {
		target.recordExchange(ctx, "expired_subject")
		return Credentials{}, identity.ErrExpired
	}
	for _, s := range delegatedScopes {
		if !subj.Access.HasScope(s) {
			target.recordExchange(ctx, "scope_denied")
			return Credentials{}, ErrScopeDenied
		}
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			target.recordExchange(ctx, "timeout")
		}
		return Credentials{}, err
	}

	callCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	ep, err := e.trust.Endpoints(callCtx)
	if err != nil {
		return Credentials{}, target.transportError(ctx, callCtx)
	}
	if ep.TokenURL == "" {
		target.recordExchange(ctx, "unavailable")
		return Credentials{}, identity.ErrUnavailable
	}

	rawToken, err := e.requestExchange(ctx, callCtx, ep.TokenURL, subj.Raw(), target, delegatedScopes)
	if err != nil {
		return Credentials{}, err
	}

	access, err := e.trust.DelegatedAccess(callCtx, rawToken, target.profile)
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled) && ctx.Err() != nil:
			return Credentials{}, context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			target.recordExchange(ctx, "timeout")
			return Credentials{}, context.DeadlineExceeded
		case errors.Is(err, identity.ErrUnavailable):
			target.recordExchange(ctx, "unavailable")
			return Credentials{}, identity.ErrUnavailable
		default:
			target.recordExchange(ctx, "invalid_reply")
			return Credentials{}, ErrInvalidReply
		}
	}
	if !consistentDelegation(subj.Access, access, delegatedScopes) {
		target.recordExchange(ctx, "invalid_reply")
		return Credentials{}, ErrInvalidReply
	}
	target.recordExchange(ctx, "accepted")
	return Credentials{Access: access, raw: rawToken}, nil
}

func (e *Exchanger) requestExchange(ctx, callCtx context.Context, tokenURL, subjectRaw string, target frozenTarget, delegatedScopes []string) (string, error) {
	form := url.Values{
		"grant_type":           {tokenExchangeGrant},
		"subject_token":        {subjectRaw},
		"subject_token_type":   {accessTokenType},
		"requested_token_type": {accessTokenType},
		"audience":             {target.profile.Audience},
	}
	tokenRequestScopes := delegatedScopes
	if target.audienceScope != "" && !slices.Contains(tokenRequestScopes, target.audienceScope) {
		tokenRequestScopes = append(slices.Clone(tokenRequestScopes), target.audienceScope)
	}
	form.Set("scope", strings.Join(tokenRequestScopes, " "))

	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		target.recordExchange(ctx, "unavailable")
		return "", identity.ErrUnavailable
	}
	httpReq.SetBasicAuth(e.escapedClientID, e.escapedClientSecret)
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := e.client.Do(httpReq)
	if err != nil {
		return "", target.transportError(ctx, callCtx)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, min(e.maxBytes, 4<<10)))
		if readErr != nil || ctx.Err() != nil || callCtx.Err() != nil {
			return "", target.transportError(ctx, callCtx)
		}
		outcome, err := classifyExchangeStatus(resp.StatusCode, body)
		target.recordExchange(ctx, outcome)
		return "", err
	}
	if resp.ContentLength > e.maxBytes {
		target.recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, e.maxBytes+1))
	if err != nil || ctx.Err() != nil || callCtx.Err() != nil {
		return "", target.transportError(ctx, callCtx)
	}
	if int64(len(body)) > e.maxBytes {
		target.recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	rawToken, ok := parseExchangeReply(body)
	if !ok {
		target.recordExchange(ctx, "invalid_reply")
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

func validDelegationScope(s string) bool {
	return identity.ValidScope(s) && s != "openid" && s != "offline_access"
}

func normalizeScopes(in []string) ([]string, bool) {
	if len(in) == 0 {
		return nil, false
	}
	scopes := make([]string, 0, len(in))
	for _, s := range in {
		if !validDelegationScope(s) {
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

func (target frozenTarget) transportError(parent, call context.Context) error {
	if errors.Is(parent.Err(), context.Canceled) {
		return context.Canceled
	}
	if errors.Is(parent.Err(), context.DeadlineExceeded) || errors.Is(call.Err(), context.DeadlineExceeded) {
		target.recordExchange(parent, "timeout")
		return context.DeadlineExceeded
	}
	target.recordExchange(parent, "unavailable")
	return identity.ErrUnavailable
}

func classifyExchangeStatus(status int, body []byte) (string, error) {
	if status != http.StatusBadRequest && status != http.StatusForbidden {
		return "unavailable", identity.ErrUnavailable
	}
	var parsed exchangeError
	_ = jsonv2.Unmarshal(body, &parsed)
	if parsed.Error == "invalid_client" || parsed.Error == "unauthorized_client" {
		return "unavailable", identity.ErrUnavailable
	}
	if status == http.StatusBadRequest && (parsed.Error == "invalid_grant" ||
		(parsed.Error == "invalid_request" && strings.EqualFold(parsed.ErrorDescription, "Invalid token"))) {
		return "invalid_grant", identity.ErrInvalid
	}
	return "rejected", ErrExchangeDenied
}

func (target frozenTarget) recordExchange(ctx context.Context, outcome string) {
	name := target.name
	if name == "" {
		name = "unknown"
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "delegation exchange", slog.String("outcome", outcome), slog.String("target", name))
	trace.SpanFromContext(ctx).AddEvent("delegation exchange", trace.WithAttributes(
		attribute.String("outcome", outcome), attribute.String("target", name)))
}
