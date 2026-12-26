package redis

import (
	"crypto/tls"
	"fmt"
	"math"
	"regexp"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
	"github.com/redis/go-redis/v9/maintnotifications"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	defaultPoolTimeout  = 15 * time.Millisecond
	defaultDialTimeout  = 100 * time.Millisecond
	defaultReadTimeout  = 120 * time.Millisecond
	defaultWriteTimeout = 90 * time.Millisecond
	maxTimeoutMillis    = math.MaxInt64 / int64(time.Millisecond)
)

type Config struct {
	Address            string `yaml:"Address"`
	User               string `yaml:"User"`
	PasswordFile       string `yaml:"PasswordFile"`
	CAFile             string `yaml:"CAFile"`
	MaxConns           int    `yaml:"MaxConns"`
	PoolTimeoutMillis  int64  `yaml:"PoolTimeoutMillis"`
	DialTimeoutMillis  int64  `yaml:"DialTimeoutMillis"`
	ReadTimeoutMillis  int64  `yaml:"ReadTimeoutMillis"`
	WriteTimeoutMillis int64  `yaml:"WriteTimeoutMillis"`
}

var (
	ErrConfig = configerr.New("redis")
	userName  = regexp.MustCompile("^[a-z][a-z0-9_-]{0,62}$")
)

func timeoutOrDefault(ms int64, fallback time.Duration) (time.Duration, bool) {
	if ms == 0 {
		return fallback, true
	}
	if ms < 0 || ms > maxTimeoutMillis {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

func NewClient(cfg Config) (*goredis.Client, error) {
	if !userName.MatchString(cfg.User) {
		return nil, fmt.Errorf("%w: User must match %s", ErrConfig.Field("User", configerr.Invalid), userName)
	}
	if cfg.MaxConns < 1 || cfg.MaxConns > math.MaxInt32 {
		return nil, fmt.Errorf("%w: MaxConns must be between 1 and %d", ErrConfig.Field("MaxConns", configerr.OutOfRange), math.MaxInt32)
	}
	poolTimeout, ok := timeoutOrDefault(cfg.PoolTimeoutMillis, defaultPoolTimeout)
	if !ok {
		return nil, ErrConfig.Field("PoolTimeoutMillis", configerr.OutOfRange)
	}
	dialTimeout, ok := timeoutOrDefault(cfg.DialTimeoutMillis, defaultDialTimeout)
	if !ok {
		return nil, ErrConfig.Field("DialTimeoutMillis", configerr.OutOfRange)
	}
	readTimeout, ok := timeoutOrDefault(cfg.ReadTimeoutMillis, defaultReadTimeout)
	if !ok {
		return nil, ErrConfig.Field("ReadTimeoutMillis", configerr.OutOfRange)
	}
	writeTimeout, ok := timeoutOrDefault(cfg.WriteTimeoutMillis, defaultWriteTimeout)
	if !ok {
		return nil, ErrConfig.Field("WriteTimeoutMillis", configerr.OutOfRange)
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

	logging.Disable()
	return goredis.NewClient(&goredis.Options{
		Addr:     cfg.Address,
		Username: cfg.User,
		Password: password,
		TLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: host,
			MinVersion: tls.VersionTLS12,
		},
		Protocol:                 3,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		MaxRetries:               -1,
		DialerRetries:            1,
		ContextTimeoutEnabled:    true,
		PoolSize:                 cfg.MaxConns,
		MaxActiveConns:           cfg.MaxConns,
		MaxConcurrentDials:       min(2, cfg.MaxConns),
		PipelinePoolSize:         -1,
		PoolTimeout:              poolTimeout,
		DialTimeout:              dialTimeout,
		ReadTimeout:              readTimeout,
		WriteTimeout:             writeTimeout,
	}), nil
}
