// Package redis constructs fail-closed, TLS-verified RESP3 go-redis clients
// with ACL authentication, bounded pools, no retries, and short command timeouts.
package redis

import (
	"crypto/tls"
	"fmt"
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

// Config configures a fail-closed Valkey/Redis TLS client connection pool.
type Config struct {
	// Address is the host:port endpoint; TLS ServerName is verified against host.
	Address string `yaml:"Address"`
	// User is the lowercase ACL username (^[a-z][a-z0-9_-]{0,62}$).
	User string `yaml:"User"`
	// PasswordFile points to a secret file containing the ACL password.
	PasswordFile string `yaml:"PasswordFile"`
	// CAFile points to a PEM CA bundle or tlsroots.System.
	CAFile string `yaml:"CAFile"`
	// MaxConns bounds both PoolSize and MaxActiveConns (1..math.MaxInt32).
	MaxConns int `yaml:"MaxConns"`
}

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
		return nil, fmt.Errorf("%w: User must match %s", ErrConfig.Field("User", configerr.Invalid), userName)
	}
	if cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, fmt.Errorf("%w: MaxConns must be between 1 and %d", ErrConfig.Field("MaxConns", configerr.OutOfRange), math.MaxInt32)
	}
	host, _, err := endpoint.Target(cfg.Address)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrConfig.Field("Address", configerr.Invalid), err)
	}
	roots, err := tlsroots.Load(cfg.CAFile)
	if err != nil {
		issue := ErrConfig.Field("CAFile", configerr.FileReason(err, tlsroots.ErrInvalid))
		return nil, fmt.Errorf("%w: %w", issue, err)
	}
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		issue := ErrConfig.Field("PasswordFile", configerr.FileReason(err, secretfile.ErrInvalid))
		return nil, fmt.Errorf("%w: %w", issue, err)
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

		Protocol:                  3,
		DisableIdentity:           true,
		PushNotificationProcessor: goredis.NewVoidPushNotificationProcessor(),
		MaintNotificationsConfig:  &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},

		PoolSize:           cfg.MaxConns,
		MaxActiveConns:     cfg.MaxConns,
		MaxConcurrentDials: 2,
		PipelinePoolSize:   -1,

		MaxRetries:            -1,
		DialerRetries:         1,
		ContextTimeoutEnabled: true,
		PoolTimeout:           15 * time.Millisecond,
		DialTimeout:           100 * time.Millisecond,
		ReadTimeout:           120 * time.Millisecond,
		WriteTimeout:          90 * time.Millisecond,
	}), nil
}
