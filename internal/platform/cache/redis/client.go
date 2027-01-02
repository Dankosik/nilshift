// Package redis constructs fail-closed, TLS-verified RESP3 go-redis clients
// with ACL authentication, bounded pools, no retries, and short command timeouts.
package redis

import (
	"crypto/tls"
	"log/slog"
	"math"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/tlsroots"
)

const (
	maxUserLen            = 63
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

// ErrConfig wraps invalid or unreadable Redis client configuration errors.
var ErrConfig = configerr.New("redis")

// NewClient validates cfg and returns a RESP3 *goredis.Client configured with
// TLS 1.2+ certificate verification, disabled client identity/maintenance push
// handlers, zero command retries, and short bounded timeouts (15ms pool,
// 100ms dial, 120ms read, 90ms write). Callers own closing the returned client.
func NewClient(cfg Config) (*goredis.Client, error) {
	if !validUser(cfg.User) {
		return nil, ErrConfig.Field("User", configerr.Invalid)
	}
	if cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, ErrConfig.Field("MaxConns", configerr.OutOfRange)
	}
	host, _, err := endpoint.Target(cfg.Address)
	if err != nil {
		return nil, ErrConfig.Field("Address", configerr.Invalid)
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

func validUser(user string) bool {
	if user == "" || len(user) > maxUserLen || !isLowerAlpha(user[0]) {
		return false
	}
	for i := 1; i < len(user); i++ {
		if !isUserByte(user[i]) {
			return false
		}
	}
	return true
}

func isLowerAlpha(b byte) bool {
	return b >= 'a' && b <= 'z'
}

func isUserByte(b byte) bool {
	return isLowerAlpha(b) || (b >= '0' && b <= '9') || b == '_' || b == '-'
}
