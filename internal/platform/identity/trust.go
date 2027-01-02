// Package identity provides fail-closed OIDC discovery, JWKS caching, and
// RFC 9068 single-audience JWT verification for bearer access tokens,
// delegated access tokens, login ID tokens, and backchannel logout tokens.
package identity

import (
	"cmp"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web/httpclient"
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
	// ErrConfig wraps invalid identity trust or profile configuration errors.
	ErrConfig = configerr.New("identity")
	// ErrUnavailable reports that OIDC discovery, JWKS, or the Trust instance is closed, uninitialized, expired, or unreachable.
	ErrUnavailable = errors.New("identity dependency unavailable")
	// ErrInvalid reports a syntactically, cryptographically, or semantically invalid token.
	ErrInvalid = errors.New("invalid identity token")
	// ErrExpired wraps ErrInvalid when a token's exp claim has passed beyond ClockSkew.
	ErrExpired = fmt.Errorf("expired: %w", ErrInvalid)

	errSourceTimeout   = fmt.Errorf("timeout: %w", ErrUnavailable)
	errClockSkew       = fmt.Errorf(clockSkewRangeMessage, maxClockSkew, ErrConfig.Field("ClockSkew", configerr.OutOfRange))
	errClockSkewMillis = fmt.Errorf(clockSkewRangeMessage, maxClockSkew, ErrConfig.Field("ClockSkewMillis", configerr.OutOfRange))
)

// TrustSource configures an OIDC issuer trust anchor loaded from configuration files.
type TrustSource struct {
	// Issuer is the canonical HTTPS OIDC issuer URL (no query, fragment, or uncleaned path).
	Issuer string `json:"Issuer" yaml:"Issuer"`
	// CAFile is a PEM certificate bundle path or tlsroots.System.
	CAFile string `json:"CAFile" yaml:"CAFile"`
	// ClockSkewMillis bounds acceptable token clock skew in milliseconds (default 30s, max 2m).
	ClockSkewMillis int64 `json:"ClockSkewMillis,omitempty" yaml:"ClockSkewMillis,omitempty"`
	// AllowedAlgs restricts accepted asymmetric JWS algorithms (defaults to ["RS256"]).
	AllowedAlgs []string `json:"AllowedAlgs,omitempty" yaml:"AllowedAlgs,omitempty"`
}

// LogValue redacts TrustSource from structured logs.
func (TrustSource) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Validate checks Issuer, CAFile, ClockSkewMillis, and AllowedAlgs.
func (s TrustSource) Validate() error {
	if err := validateIssuer(s.Issuer); err != nil {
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

// OpenTrust validates src, loads its TLS roots, and constructs a Trust with
// platform defaults (1s fetch timeout, 64 KiB max document size, 1m refresh
// interval, 1h max key age). Call Close when done.
func OpenTrust(src TrustSource) (*Trust, error) {
	if err := src.Validate(); err != nil {
		return nil, err
	}
	roots, err := tlsroots.Load(src.CAFile)
	if err != nil {
		if src.CAFile == tlsroots.System {
			return nil, fmt.Errorf("load identity system trust store: %w", ErrConfig.Field("CAFile", configerr.Unreadable))
		}
		return nil, fmt.Errorf("load identity CA file: %w", ErrConfig.File("CAFile", err, tlsroots.ErrInvalid))
	}
	return NewTrust(Config{
		Issuer:          src.Issuer,
		Roots:           roots,
		ClockSkew:       time.Duration(src.ClockSkewMillis) * time.Millisecond,
		AllowedAlgs:     src.AllowedAlgs,
		Timeout:         defaultTrustTimeout,
		MaxBytes:        defaultTrustMaxBytes,
		RefreshInterval: defaultTrustRefresh,
		MaxAge:          defaultTrustMaxAge,
	})
}

// Config configures a Trust instance directly with explicit TLS roots,
// timeouts, and JWKS cache bounds.
type Config struct {
	// Issuer is the canonical HTTPS OIDC issuer URL.
	Issuer string
	// Roots is the non-empty x509.CertPool trusted for discovery, JWKS, and Client calls.
	Roots *x509.CertPool
	// ClockSkew bounds acceptable token clock skew (default 30s when zero, max 2m).
	ClockSkew time.Duration
	// AllowedAlgs restricts accepted asymmetric JWS algorithms (defaults to ["RS256"]).
	AllowedAlgs []string
	// MaxAge bounds how long cached JWKS keys remain usable without a refresh; must be >= RefreshInterval.
	MaxAge time.Duration
	// RefreshInterval sets the minimum interval between JWKS refresh attempts.
	RefreshInterval time.Duration
	// Timeout bounds discovery and JWKS HTTP requests.
	Timeout time.Duration
	// MaxBytes bounds discovery and JWKS HTTP response bodies.
	MaxBytes int64
	// Now optionally overrides the clock used for cache expiry and token time checks.
	Now func() time.Time
}

// Trust manages OIDC discovery metadata and a bounded, fail-closed JWKS cache
// for one issuer over TLS 1.3. It is safe for concurrent use; call Close to
// stop refreshes and release idle connections.
type Trust struct {
	cfg         Config
	allowedAlgs []jose.SignatureAlgorithm
	transport   *http.Transport
	ctx         context.Context //nolint:containedctx // Trust lifecycle context canceled on Close
	cancel      context.CancelFunc

	mu             sync.Mutex
	endpoints      Endpoints
	refreshPending chan struct{}
	keys           map[string]jose.JSONWebKey
	validUntil     time.Time
	nextAttempt    time.Time
	refreshErr     error
}

// LogValue redacts Trust from structured logs.
func (*Trust) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (t *Trust) initialized() bool {
	return t != nil && t.ctx != nil
}

type keySnapshot struct {
	keys       map[string]jose.JSONWebKey
	refreshErr error
}

func validateIssuer(issuer string) error {
	if !validHTTPSURL(issuer) {
		return fmt.Errorf("identity issuer must be a canonical HTTPS URL: %w", ErrConfig.Field("Issuer", configerr.Invalid))
	}
	return nil
}

// NewTrust validates cfg and creates an initialized Trust. Discovery and JWKS
// fetching happen lazily on first Ready, Endpoints, TokenEndpoint, or verify call.
func NewTrust(cfg Config) (*Trust, error) {
	if err := validateIssuer(cfg.Issuer); err != nil {
		return nil, err
	}
	if cfg.Roots == nil || cfg.Roots.Equal(x509.NewCertPool()) {
		return nil, fmt.Errorf("identity trust requires non-empty certificate roots: %w", ErrConfig.Field("Roots", configerr.Required))
	}
	if cfg.ClockSkew < 0 || cfg.ClockSkew > maxClockSkew {
		return nil, errClockSkew
	}
	cfg.ClockSkew = cmp.Or(cfg.ClockSkew, defaultClockSkew)
	algs, err := parseAllowedAlgs(cfg.AllowedAlgs)
	if err != nil {
		return nil, err
	}
	switch {
	case cfg.RefreshInterval <= 0:
		return nil, fmt.Errorf("identity refresh interval must be positive: %w", ErrConfig.Field("RefreshInterval", configerr.OutOfRange))
	case cfg.MaxAge < cfg.RefreshInterval:
		return nil, fmt.Errorf("identity max age must be at least the refresh interval: %w", ErrConfig.Field("MaxAge", configerr.Conflict))
	case cfg.Timeout <= 0:
		return nil, fmt.Errorf("identity timeout must be positive: %w", ErrConfig.Field("Timeout", configerr.OutOfRange))
	case cfg.MaxBytes <= 0:
		return nil, fmt.Errorf("identity max bytes must be positive: %w", ErrConfig.Field("MaxBytes", configerr.OutOfRange))
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.AllowedAlgs = make([]string, len(algs))
	for i, alg := range algs {
		cfg.AllowedAlgs[i] = string(alg)
	}
	transport := newTrustTransport(cfg.Roots, cfg.Timeout)
	cfg.Roots = nil

	ctx, cancel := context.WithCancel(context.Background())
	return &Trust{
		cfg:         cfg,
		allowedAlgs: algs,
		transport:   transport,
		ctx:         ctx,
		cancel:      cancel,
	}, nil
}

func validHTTPSURL(raw string) bool {
	u, err := httpclient.ParseBaseURL(raw)
	if err != nil || u.String() != raw || strings.ContainsAny(raw, "%*;") {
		return false
	}
	if u.Path != "" && path.Clean(u.Path) != u.Path {
		return false
	}
	return true
}

// Issuer returns the configured canonical issuer URL, or "" if t is nil.
func (t *Trust) Issuer() string {
	if t == nil {
		return ""
	}
	return t.cfg.Issuer
}

// ClockSkew returns the configured token clock skew allowance, or 0 if t is nil.
func (t *Trust) ClockSkew() time.Duration {
	if t == nil {
		return 0
	}
	return t.cfg.ClockSkew
}

// Now returns the current time from t's clock (or time.Now when unset).
func (t *Trust) Now() time.Time {
	if t == nil || t.cfg.Now == nil {
		return time.Now()
	}
	return t.cfg.Now()
}

// Close cancels t's background lifecycle, waits for any in-flight JWKS refresh
// to finish, and closes idle transport connections. Subsequent verifications
// fail closed with ErrUnavailable.
func (t *Trust) Close() {
	if t == nil || t.cancel == nil {
		return
	}
	t.cancel()
	t.mu.Lock()
	pending := t.refreshPending
	t.mu.Unlock()
	if pending != nil {
		<-pending
	}
	t.transport.CloseIdleConnections()
}

// Ready ensures t holds at least one valid cached signing key, triggering a
// single-flight refresh when due and returning the refresh error on failure.
func (t *Trust) Ready(ctx context.Context) error {
	snap := t.snapshot(ctx)
	if len(snap.keys) > 0 {
		return nil
	}
	return snap.refreshErr
}

func (t *Trust) contextErr(ctx context.Context) error {
	if t.ctx.Err() != nil {
		return ErrUnavailable
	}
	return ctx.Err()
}

func (t *Trust) snapshot(ctx context.Context) keySnapshot {
	if !t.initialized() {
		return keySnapshot{refreshErr: ErrUnavailable}
	}
	snap, pending := t.trySnapshot(ctx)
	if pending == nil {
		return snap
	}
	select {
	case <-ctx.Done():
	case <-pending:
	}
	return t.finishSnapshot(ctx)
}

func (t *Trust) trySnapshot(ctx context.Context) (keySnapshot, <-chan struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.contextErr(ctx); err != nil {
		return keySnapshot{refreshErr: err}, nil
	}
	now := t.cfg.Now()
	if t.refreshPending == nil && !now.Before(t.nextAttempt) {
		t.refreshPending = make(chan struct{})
		go t.refresh(t.endpoints)
	}
	if t.refreshPending != nil {
		return keySnapshot{}, t.refreshPending
	}
	return t.snapshotAtLocked(now), nil
}

func (t *Trust) finishSnapshot(ctx context.Context) keySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.contextErr(ctx); err != nil {
		return keySnapshot{refreshErr: err}
	}
	return t.snapshotAtLocked(t.cfg.Now())
}

func (t *Trust) snapshotAtLocked(now time.Time) keySnapshot {
	if len(t.keys) == 0 || !now.Before(t.validUntil) {
		return keySnapshot{refreshErr: cmp.Or(t.refreshErr, ErrUnavailable)}
	}
	return keySnapshot{keys: t.keys, refreshErr: t.refreshErr}
}

func (t *Trust) refresh(ep Endpoints) {
	var keys map[string]jose.JSONWebKey
	var err error
	if ep.JWKSURL == "" {
		ep, err = t.fetchDiscovery(t.ctx)
	}
	if err == nil {
		keys, err = t.fetchKeys(t.ctx, ep.JWKSURL)
	}
	t.mu.Lock()
	now := t.cfg.Now()
	t.nextAttempt = now.Add(t.cfg.RefreshInterval)
	t.refreshErr = err
	if err == nil {
		t.endpoints = ep
		t.keys = keys
		t.validUntil = now.Add(t.cfg.MaxAge)
	}
	close(t.refreshPending)
	t.refreshPending = nil
	t.mu.Unlock()
	if reason := AuthSourceFailure(err); reason != "" && t.ctx.Err() == nil {
		slog.LogAttrs(t.ctx, slog.LevelWarn, "identity trust refresh", slog.String("outcome", string(reason)))
	}
}
