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

	"example.com/backend/internal/platform/endpoint"
	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

const (
	defaultTokenTimeout = 5 * time.Second
	CookieKeyBytes      = 32
)

var ErrForbidden = errors.New("account or scope denied")

type Identity struct {
	Issuer  string
	Subject string
}

func (Identity) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Accounts struct {
	Lookup  func(context.Context, *pgxpool.Pool, Identity) (uuid.UUID, error)
	OnLogin func(context.Context, *pgxpool.Pool, Identity) error
}

type SessionSettings struct {
	identity.Profile `yaml:",inline"`
	Origin           string        `yaml:"Origin"`
	Scope            string        `yaml:"Scope"`
	AttemptTTL       time.Duration `yaml:"AttemptTTL"`
	IdleTTL          time.Duration `yaml:"IdleTTL"`
	AbsoluteTTL      time.Duration `yaml:"AbsoluteTTL"`
	TokenTimeout     time.Duration `yaml:"TokenTimeout"`
}

type Config struct {
	SessionSettings
	ClientSecret       string
	CookieKey          []byte
	PreviousCookieKeys [][]byte
}

func (Config) String() string       { return "[redacted]" }
func (Config) GoString() string     { return "browser.Config{[redacted]}" }
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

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

func (Server) String() string        { return "[redacted]" }
func (Server) GoString() string      { return "browser.Server{[redacted]}" }
func (*Server) LogValue() slog.Value { return slog.StringValue("[redacted]") }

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
	for _, k := range cfg.PreviousCookieKeys {
		if len(k) != CookieKeyBytes {
			return identity.ErrConfig.Field("PreviousCookieKeys", configerr.Invalid)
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
