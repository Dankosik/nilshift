package identity

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	defaultTrustTimeout        = time.Second
	defaultTrustMaxBytes int64 = 64 << 10
	defaultTrustRefresh        = time.Minute
	defaultTrustMaxAge         = time.Hour
	defaultClockSkew           = 30 * time.Second
	maxClockSkew               = 2 * time.Minute
)

const clockSkewRangeMessage = "identity clock skew must be between 0 and %s: %w"

var (
	ErrConfig         = configerr.New("identity")
	ErrUnavailable    = errors.New("identity dependency unavailable")
	ErrRefreshLimited = fmt.Errorf("refresh limited: %w", ErrUnavailable)
	ErrInvalid        = errors.New("invalid identity token")
	ErrExpired        = fmt.Errorf("expired: %w", ErrInvalid)

	errClockSkew       = fmt.Errorf(clockSkewRangeMessage, maxClockSkew, ErrConfig.Field("ClockSkew", configerr.OutOfRange))
	errClockSkewMillis = fmt.Errorf(clockSkewRangeMessage, maxClockSkew, ErrConfig.Field("ClockSkewMillis", configerr.OutOfRange))
)

type TrustSource struct {
	Issuer          string   `json:"Issuer" yaml:"Issuer"`
	CAFile          string   `json:"CAFile" yaml:"CAFile"`
	JWKSURL         string   `json:"JWKSURL,omitempty" yaml:"JWKSURL,omitempty"`
	ClockSkewMillis int64    `json:"ClockSkewMillis,omitempty" yaml:"ClockSkewMillis,omitempty"`
	AllowedAlgs     []string `json:"AllowedAlgs,omitempty" yaml:"AllowedAlgs,omitempty"`
}

func (TrustSource) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (s TrustSource) Validate() error {
	if err := validateTrustURLs(s.Issuer, s.JWKSURL); err != nil {
		return err
	}
	if s.CAFile == "" || strings.TrimSpace(s.CAFile) != s.CAFile {
		return fmt.Errorf("identity CA file is required: %w", ErrConfig.Field("CAFile", configerr.Required))
	}
	if s.ClockSkewMillis < 0 || s.ClockSkewMillis > maxClockSkew.Milliseconds() {
		return errClockSkewMillis
	}
	_, err := parseAllowedAlgs(s.AllowedAlgs)
	return err
}

func OpenTrust(src TrustSource) (*Trust, error) {
	if err := src.Validate(); err != nil {
		return nil, err
	}
	roots, err := tlsroots.Load(src.CAFile)
	if err != nil {
		if src.CAFile == tlsroots.System {
			return nil, fmt.Errorf("load identity system trust store: %w", ErrConfig.Field("CAFile", configerr.Unreadable))
		}
		return nil, fmt.Errorf("load identity CA file: %w", ErrConfig.Field("CAFile", configerr.FileReason(err, tlsroots.ErrInvalid)))
	}
	return NewTrust(Config{
		Issuer:          src.Issuer,
		Roots:           roots,
		JWKSURL:         src.JWKSURL,
		ClockSkew:       time.Duration(src.ClockSkewMillis) * time.Millisecond,
		AllowedAlgs:     src.AllowedAlgs,
		Timeout:         defaultTrustTimeout,
		MaxBytes:        defaultTrustMaxBytes,
		RefreshInterval: defaultTrustRefresh,
		MaxAge:          defaultTrustMaxAge,
	})
}

type Config struct {
	Issuer          string
	Roots           *x509.CertPool
	JWKSURL         string
	ClockSkew       time.Duration
	AllowedAlgs     []string
	MaxAge          time.Duration
	RefreshInterval time.Duration
	Timeout         time.Duration
	MaxBytes        int64
	Now             func() time.Time
}

type Trust struct {
	cfg         Config
	allowedAlgs []jose.SignatureAlgorithm
	transport   *http.Transport
	ctx         context.Context //nolint:containedctx // Trust lifecycle context canceled on Close
	cancel      context.CancelFunc

	mu              sync.Mutex
	discoverPending chan struct{}
	endpoints       *Endpoints

	refreshPending chan struct{}
	keys           map[string]jose.JSONWebKey
	validUntil     time.Time
	nextAttempt    time.Time
	refreshFailed  bool
}

func (*Trust) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (t *Trust) initialized() bool {
	return t != nil && t.ctx != nil
}

type keySnapshot struct {
	keys       map[string]jose.JSONWebKey
	refreshErr error
}

func validateTrustURLs(issuer, jwksURL string) error {
	if !validHTTPSURL(issuer) {
		return fmt.Errorf("identity issuer must be a canonical HTTPS URL: %w", ErrConfig.Field("Issuer", configerr.Invalid))
	}
	if jwksURL != "" && !validHTTPSURL(jwksURL) {
		return fmt.Errorf("identity JWKS URL must be a canonical HTTPS URL: %w", ErrConfig.Field("JWKSURL", configerr.Invalid))
	}
	return nil
}

func NewTrust(cfg Config) (*Trust, error) {
	if err := validateTrustURLs(cfg.Issuer, cfg.JWKSURL); err != nil {
		return nil, err
	}
	if cfg.Roots == nil || cfg.Roots.Equal(x509.NewCertPool()) {
		return nil, fmt.Errorf("identity trust requires non-empty certificate roots: %w", ErrConfig.Field("Roots", configerr.Required))
	}
	if cfg.ClockSkew < 0 || cfg.ClockSkew > maxClockSkew {
		return nil, errClockSkew
	}
	if cfg.ClockSkew == 0 {
		cfg.ClockSkew = defaultClockSkew
	}
	algs, err := parseAllowedAlgs(cfg.AllowedAlgs)
	if err != nil {
		return nil, err
	}
	if cfg.RefreshInterval <= 0 {
		return nil, fmt.Errorf("identity refresh interval must be positive: %w", ErrConfig.Field("RefreshInterval", configerr.OutOfRange))
	}
	if cfg.MaxAge < cfg.RefreshInterval {
		return nil, fmt.Errorf("identity max age must be at least the refresh interval: %w", ErrConfig.Field("MaxAge", configerr.Conflict))
	}
	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("identity timeout must be positive: %w", ErrConfig.Field("Timeout", configerr.OutOfRange))
	}
	if cfg.MaxBytes <= 0 {
		return nil, fmt.Errorf("identity max bytes must be positive: %w", ErrConfig.Field("MaxBytes", configerr.OutOfRange))
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.AllowedAlgs = make([]string, len(algs))
	for i, alg := range algs {
		cfg.AllowedAlgs[i] = string(alg)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &Trust{
		cfg:         cfg,
		allowedAlgs: algs,
		transport:   newTrustTransport(cfg.Roots),
		ctx:         ctx,
		cancel:      cancel,
	}
	if cfg.JWKSURL != "" {
		t.endpoints = &Endpoints{JWKSURL: cfg.JWKSURL}
	}
	return t, nil
}

func validHTTPSURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.String() != raw ||
		strings.HasSuffix(u.Host, ":") || strings.ContainsAny(raw, "?#%*;") || !endpoint.ValidURLHost(u) {
		return false
	}
	if u.Path != "" && path.Clean(u.Path) != u.Path {
		return false
	}
	return true
}

func (t *Trust) Issuer() string {
	if t == nil {
		return ""
	}
	return t.cfg.Issuer
}

func (t *Trust) ClockSkew() time.Duration {
	if t == nil {
		return 0
	}
	return t.cfg.ClockSkew
}

func (t *Trust) Now() time.Time {
	if t == nil || t.cfg.Now == nil {
		return time.Now()
	}
	return t.cfg.Now()
}

func (t *Trust) Close() {
	if t == nil || t.cancel == nil {
		return
	}
	t.cancel()
	t.mu.Lock()
	pending := t.refreshPending
	discoverPending := t.discoverPending
	t.mu.Unlock()
	if pending != nil {
		<-pending
	}
	if discoverPending != nil {
		<-discoverPending
	}
	t.transport.CloseIdleConnections()
}

func (t *Trust) Ready(ctx context.Context) error {
	snap := t.snapshot(ctx)
	if len(snap.keys) > 0 {
		return nil
	}
	return snap.refreshErr
}

func (t *Trust) snapshot(ctx context.Context) keySnapshot {
	if !t.initialized() {
		return keySnapshot{refreshErr: ErrUnavailable}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		return keySnapshot{refreshErr: ErrUnavailable}
	}
	if err := ctx.Err(); err != nil {
		return keySnapshot{refreshErr: err}
	}
	now := t.cfg.Now()
	if t.refreshPending == nil && !now.Before(t.nextAttempt) {
		t.refreshPending = make(chan struct{})
		go t.refresh(context.WithoutCancel(ctx))
	}
	pending := t.refreshPending
	if pending != nil {
		t.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-pending:
		}
		t.mu.Lock()
		now = t.cfg.Now()
	}
	if t.ctx.Err() != nil {
		return keySnapshot{refreshErr: ErrUnavailable}
	}
	if err := ctx.Err(); err != nil {
		return keySnapshot{refreshErr: err}
	}
	keys := t.keys
	if !now.Before(t.validUntil) {
		keys = nil
	}
	if pending == nil && t.refreshFailed {
		return keySnapshot{keys: keys, refreshErr: ErrRefreshLimited}
	}
	if t.refreshFailed || len(keys) == 0 {
		return keySnapshot{keys: keys, refreshErr: ErrUnavailable}
	}
	return keySnapshot{keys: keys}
}

func (t *Trust) refresh(ctx context.Context) {
	keys, err := t.fetchKeys(ctx)
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.cfg.Now()
	t.nextAttempt = now.Add(t.cfg.RefreshInterval)
	t.refreshFailed = err != nil
	if err == nil {
		t.keys = keys
		t.validUntil = now.Add(t.cfg.MaxAge)
	}
	close(t.refreshPending)
	t.refreshPending = nil
}
