// Package browser implements a Backend-for-Frontend (BFF) OIDC browser session
// server backed by PostgreSQL. It issues __Host-session (HttpOnly, Secure,
// SameSite=Strict) and AES-256-GCM-sealed __Host-authorization cookies bound to
// issuer, client ID, and origin, enforces CSRF Origin/Sec-Fetch-Site checks on
// mutating methods, rejects mixed Authorization + session-cookie requests,
// rechecks account resolution on every request, and supports local, SSO, and
// backchannel logout with SID revocation.
package browser

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
	"example.com/backend/internal/platform/service/strict"
)

const (
	defaultTokenTimeout = 5 * time.Second
	// CookieKeyBytes is the required 32-byte AES-256 key length for Config.CookieKey and PreviousCookieKeys.
	CookieKeyBytes = 32
)

// ErrForbidden reports that an account lookup returned no active account,
// an access token lacked the required scope, or a login attempt was revoked/reused.
var ErrForbidden = errors.New("account or scope denied")

// Identity identifies a verified OIDC user passed to Accounts callbacks.
type Identity struct {
	Issuer  string
	Subject string
}

// LogValue redacts Identity from structured logs.
func (Identity) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Accounts supplies product account resolution and optional post-login hooks.
type Accounts struct {
	// Lookup resolves the active product account UUID for an OIDC Identity on
	// login and on every subsequent authenticated request. Returning pgx.ErrNoRows
	// or uuid.Nil denies access with ErrForbidden.
	Lookup func(context.Context, *pgxpool.Pool, Identity) (uuid.UUID, error)
	// OnLogin optionally provisions or updates account state during /auth/callback
	// immediately before Lookup runs.
	OnLogin func(context.Context, *pgxpool.Pool, Identity) error
}

// SessionSettings configures OIDC client identity, canonical HTTPS origin,
// optional product scope enforcement, and session/attempt lifetimes.
type SessionSettings struct {
	identity.Profile `yaml:",inline"`
	// Origin is the canonical HTTPS browser origin without default port 443 or trailing slash.
	Origin string `yaml:"Origin"`
	// Scope optionally names one product scope (neither openid nor offline_access)
	// required on the login access token; when set, Audience must also be set.
	Scope string `yaml:"Scope"`
	// AttemptTTL bounds the lifetime of encrypted login/logout state cookies.
	AttemptTTL time.Duration `yaml:"AttemptTTL"`
	// IdleTTL bounds sliding idle session expiration (extended on protected requests, not /auth/session).
	IdleTTL time.Duration `yaml:"IdleTTL"`
	// AbsoluteTTL caps total session lifetime regardless of activity; must be >= IdleTTL.
	AbsoluteTTL time.Duration `yaml:"AbsoluteTTL"`
	// TokenTimeout bounds authorization-code exchange calls (default 5s when zero).
	TokenTimeout time.Duration `yaml:"TokenTimeout"`
}

// Config combines SessionSettings with the confidential OIDC client secret and
// AES-256-GCM cookie-sealing keys.
type Config struct {
	SessionSettings
	// ClientSecret authenticates the BFF to the OIDC token endpoint via HTTP Basic auth.
	ClientSecret string
	// CookieKey is the active 32-byte AES-256-GCM key used to seal __Host-authorization cookies.
	CookieKey []byte
	// PreviousCookieKeys holds optional retired 32-byte keys still accepted for decrypting in-flight state cookies during rotation.
	PreviousCookieKeys [][]byte
}

// String redacts Config secrets.
func (Config) String() string { return "[redacted]" }

// GoString redacts Config secrets.
func (Config) GoString() string { return "browser.Config{[redacted]}" }

// LogValue redacts Config secrets from structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// MarshalText refuses serialization so Config secrets cannot leak into text formats.
func (Config) MarshalText() ([]byte, error) {
	return nil, errors.New("browser config cannot be marshaled")
}

// Server serves BFF OIDC login, callback, session inspection, logout, and
// backchannel-logout routes and guards protected HTTP handlers with server-side
// PostgreSQL sessions. Safe for concurrent use; all formatting/logging methods redact secrets.
type Server struct {
	settings     SessionSettings
	trust        *identity.Trust
	pool         *pgxpool.Pool
	accounts     Accounts
	clientSecret string
	aeads        []cipher.AEAD
	aad          []byte
	client       *http.Client
}

// String redacts Server secrets.
func (Server) String() string { return "[redacted]" }

// GoString redacts Server secrets.
func (Server) GoString() string { return "browser.Server{[redacted]}" }

// LogValue redacts Server secrets from structured logs.
func (*Server) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (s *Server) initialized() bool {
	return s != nil && s.pool != nil
}

// New validates cfg, trust, pool, and accounts.Lookup, initializes AES-256-GCM
// state-cookie ciphers bound to issuer+clientID+origin AAD, and returns a Server.
func New(cfg Config, trust *identity.Trust, pool *pgxpool.Pool, accounts Accounts) (*Server, error) {
	switch {
	case trust == nil || trust.Issuer() == "":
		return nil, fmt.Errorf("browser auth requires trust with an issuer: %w", configerr.ErrAssembly)
	case pool == nil:
		return nil, fmt.Errorf("browser auth requires a PostgreSQL pool: %w", configerr.ErrAssembly)
	case accounts.Lookup == nil:
		return nil, fmt.Errorf("browser auth requires an account resolver: %w", configerr.ErrAssembly)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.TokenTimeout == 0 {
		cfg.TokenTimeout = defaultTokenTimeout
	}
	aeads, err := buildAEADs(cfg.CookieKey, cfg.PreviousCookieKeys)
	if err != nil {
		return nil, err
	}
	return &Server{
		settings:     cfg.SessionSettings,
		trust:        trust,
		pool:         pool,
		accounts:     accounts,
		clientSecret: cfg.ClientSecret,
		aeads:        aeads,
		aad:          []byte(trust.Issuer() + "\x00" + cfg.ClientID + "\x00" + cfg.Origin),
		client:       trust.Client(0),
	}, nil
}

// Validate checks ClientID, canonical HTTPS Origin, optional Audience/Scope pairing, and TTL bounds.
func (cfg SessionSettings) Validate() error {
	switch {
	case !strict.CleanToken(cfg.ClientID):
		return fmt.Errorf("browser auth requires a non-empty ClientID without whitespace or control characters: %w", identity.ErrConfig.Field("ClientID", configerr.Invalid))
	case !validOrigin(cfg.Origin):
		return fmt.Errorf("browser auth requires a canonical HTTPS Origin: %w", identity.ErrConfig.Field("Origin", configerr.Invalid))
	}
	if cfg.Audience != "" || cfg.Scope != "" {
		if err := cfg.Profile.Validate(); err != nil {
			return fmt.Errorf("browser auth requires a canonical product Audience: %w", err)
		}
		if !identity.ValidScope(cfg.Scope) || cfg.Scope == "offline_access" || cfg.Scope == "openid" {
			return fmt.Errorf("browser auth requires one product scope other than openid or offline_access: %w", identity.ErrConfig.Field("Scope", configerr.Invalid))
		}
	}
	switch {
	case cfg.AttemptTTL <= 0:
		return fmt.Errorf("browser auth requires positive AttemptTTL: %w", identity.ErrConfig.Field("AttemptTTL", configerr.OutOfRange))
	case cfg.IdleTTL <= 0:
		return fmt.Errorf("browser auth requires positive IdleTTL: %w", identity.ErrConfig.Field("IdleTTL", configerr.OutOfRange))
	case cfg.AbsoluteTTL < cfg.IdleTTL:
		return fmt.Errorf("browser auth requires AbsoluteTTL >= IdleTTL: %w", identity.ErrConfig.Field("AbsoluteTTL", configerr.Conflict))
	case cfg.TokenTimeout < 0:
		return fmt.Errorf("browser auth requires non-negative TokenTimeout: %w", identity.ErrConfig.Field("TokenTimeout", configerr.OutOfRange))
	}
	return nil
}

// Validate checks SessionSettings, non-blank ClientSecret, and 32-byte cookie keys.
func (cfg Config) Validate() error {
	if err := cfg.SessionSettings.Validate(); err != nil {
		return err
	}
	switch {
	case strings.TrimSpace(cfg.ClientSecret) == "":
		return fmt.Errorf("browser auth requires a non-blank ClientSecret: %w", identity.ErrConfig.Field("ClientSecret", configerr.Required))
	case len(cfg.CookieKey) != CookieKeyBytes:
		return fmt.Errorf("browser cookie key must be %d bytes: %w", CookieKeyBytes, identity.ErrConfig.Field("CookieKey", configerr.Invalid))
	}
	for _, key := range cfg.PreviousCookieKeys {
		if len(key) != CookieKeyBytes {
			return fmt.Errorf("browser previous cookie key must be %d bytes: %w", CookieKeyBytes, identity.ErrConfig.Field("PreviousCookieKeys", configerr.Invalid))
		}
	}
	return nil
}

func buildAEADs(primary []byte, previous [][]byte) ([]cipher.AEAD, error) {
	keys := append([][]byte{primary}, previous...)
	aeads := make([]cipher.AEAD, 0, len(keys))
	for _, key := range keys {
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, fmt.Errorf("initialize browser cookie cipher: %w", identity.ErrConfig)
		}
		aead, err := cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, fmt.Errorf("initialize browser cookie AEAD: %w", identity.ErrConfig)
		}
		aeads = append(aeads, aead)
	}
	return aeads, nil
}

func validOrigin(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && raw == "https://"+u.Host && u.Port() != "443" && endpoint.ValidURLHost(u)
}
