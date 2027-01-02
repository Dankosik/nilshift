// Package redis constructs fail-closed, TLS-verified RESP3 go-redis clients
// with ACL authentication, bounded pools, no retries, and short command timeouts.
package redis

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"math"
	"regexp"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/tlsroots"
)

const (
	resp3Protocol         = 3
	maxConcurrentDials    = 2
	disablePipelinePool   = -1
	disableCommandRetries = -1
	singleDialAttempt     = 1
	poolTimeout           = 15 * time.Millisecond
	dialTimeout           = 100 * time.Millisecond
	readTimeout           = 120 * time.Millisecond
	writeTimeout          = 90 * time.Millisecond
)

// Config configures a fail-closed Valkey/Redis TLS client connection pool. Its
// formatted and logged representations are redacted.
type Config struct {
	// Address is the host:port endpoint; TLS ServerName is verified against host.
	Address string `json:"Address" yaml:"Address"`
	// User is the lowercase ACL username (^[a-z][a-z0-9_-]{0,62}$).
	User string `json:"User" yaml:"User"`
	// PasswordFile points to a secret file containing the ACL password.
	PasswordFile string `json:"PasswordFile" yaml:"PasswordFile"`
	// CAFile points to a PEM CA bundle or tlsroots.System.
	CAFile string `json:"CAFile" yaml:"CAFile"`
	// MaxConns bounds both PoolSize and MaxActiveConns (1..math.MaxInt32).
	MaxConns int `json:"MaxConns" yaml:"MaxConns"`
}

// String redacts Config when formatted.
func (Config) String() string { return "[redacted]" }

// GoString redacts Config in %#v formatting.
func (Config) GoString() string { return "redis.Config{[redacted]}" }

// LogValue redacts Config in structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

var (
	// ErrConfig wraps invalid or unreadable Redis client configuration errors.
	ErrConfig = configerr.New("redis")
	userName  = regexp.MustCompile("^[a-z][a-z0-9_-]{0,62}$")
)

// NewClient validates cfg and returns a RESP3 *goredis.Client configured with
// TLS 1.2+ certificate verification, disabled client identity/maintenance push
// handlers, zero command retries, and short bounded timeouts (15ms pool,
// 100ms dial, 120ms read, 90ms write). Callers own closing the returned client.
func NewClient(cfg Config) (*goredis.Client, error) {
	if !userName.MatchString(cfg.User) {
		return nil, fmt.Errorf("invalid redis user (must match %s): %w", userName, ErrConfig.Field("User", configerr.Invalid))
	}
	if cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, fmt.Errorf("invalid MaxConns (must be between 1 and %d): %w", math.MaxInt32, ErrConfig.Field("MaxConns", configerr.OutOfRange))
	}
	host, _, err := endpoint.Target(cfg.Address)
	if err != nil {
		return nil, fmt.Errorf("invalid Address (%s): %w", err.Error(), ErrConfig.Field("Address", configerr.Invalid))
	}
	roots, err := tlsroots.Load(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		return nil, ErrConfig.File("PasswordFile", err, secretfile.ErrInvalid)
	}

	return goredis.NewClient(&goredis.Options{
		Addr:     cfg.Address,
		Username: cfg.User,
		Password: password,
		TLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: host,
			MinVersion: tls.VersionTLS12,
		},

		Protocol:                  resp3Protocol,
		DisableIdentity:           true,
		PushNotificationProcessor: goredis.NewVoidPushNotificationProcessor(),
		MaintNotificationsConfig:  &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},

		PoolSize:           cfg.MaxConns,
		MaxActiveConns:     cfg.MaxConns,
		MaxConcurrentDials: min(cfg.MaxConns, maxConcurrentDials),
		PipelinePoolSize:   disablePipelinePool,

		MaxRetries:            disableCommandRetries,
		DialerRetries:         singleDialAttempt,
		ContextTimeoutEnabled: true,
		PoolTimeout:           poolTimeout,
		DialTimeout:           dialTimeout,
		ReadTimeout:           readTimeout,
		WriteTimeout:          writeTimeout,
	}), nil
}
