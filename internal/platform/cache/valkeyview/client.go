// Package valkeyview implements a fail-open Valkey/Redis sharedread.Copies
// adapter attached to a proc.Scope lifecycle. Cache errors degrade to
// sharedread.Bypass so reads fall through to the authoritative source under
// the view's participant and source concurrency limits while suppressing
// repeated outage warnings and skipping writes during shutdown.
package valkeyview

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	configuration   = configerr.New("valkeyview")
	defaultTimeouts = Timeouts{Get: 120 * time.Millisecond, Write: 90 * time.Millisecond}
	errCodecPanic   = errors.New("codec panic")
)

// Timeouts configures per-command deadlines for Valkey cache reads and fills.
type Timeouts struct {
	// Get bounds cache GET operations; must be positive and strictly less than Projection.LoadTimeout.
	Get time.Duration
	// Write bounds cache SET operations; must be positive.
	Write time.Duration
}

func (t Timeouts) check() error {
	switch {
	case t.Get <= 0:
		return errors.Join(sharedread.ErrConfig, configuration.Field("Get", configerr.OutOfRange))
	case t.Write <= 0:
		return errors.Join(sharedread.ErrConfig, configuration.Field("Write", configerr.OutOfRange))
	default:
		return nil
	}
}

// Client manages a process-owned Valkey/Redis connection for fail-open shared
// read copies and tracks outage warning suppression. Its formatted and logged
// representations are redacted.
type Client struct {
	raw          *goredis.Client
	timeouts     Timeouts
	stopping     <-chan struct{}
	lookupOutage atomic.Bool
}

// String redacts Client when formatted.
func (*Client) String() string { return "[redacted]" }

// GoString redacts Client in %#v formatting.
func (*Client) GoString() string { return "valkeyview.Client{[redacted]}" }

// LogValue redacts Client in structured logs.
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (c *Client) ready() bool {
	return c != nil && c.raw != nil
}

func (c *Client) isStopping() bool {
	select {
	case <-c.stopping:
		return true
	default:
		return false
	}
}

// Attach connects a Valkey Client with default timeouts (120ms Get, 90ms Write)
// and registers cleanup on life. If cfg is nil, Attach returns (nil, nil) to
// disable remote copies while keeping source and participant limits active.
func Attach(life *proc.Scope, cfg *redis.Config) (*Client, error) {
	return AttachWithTimeouts(life, cfg, defaultTimeouts)
}

// AttachWithTimeouts connects a Valkey Client using explicit command timeouts
// and registers cleanup on life. If cfg is nil, it returns (nil, nil).
func AttachWithTimeouts(life *proc.Scope, cfg *redis.Config, timeouts Timeouts) (*Client, error) {
	if cfg == nil {
		return nil, nil //nolint:nilnil // An omitted cache disables remote copies.
	}
	if err := timeouts.check(); err != nil {
		return nil, err
	}
	raw, err := redis.NewClient(*cfg)
	if err != nil {
		return nil, err
	}
	if err := life.OwnCloser(raw); err != nil {
		return nil, err
	}
	return &Client{raw: raw, timeouts: timeouts, stopping: life.Stopping()}, nil
}

type copies[V any] struct {
	client *Client
	ttl    time.Duration
}

// JSON returns a fail-open JSON-encoded sharedread.Copies[V] backed by c with
// expiration ttl (must be a positive whole number of milliseconds). Returns nil
// if c is nil. Misses, malformed JSON (strict RejectUnknownMembers), or
// validation failures return sharedread.Refill; transport, timeout, auth, or
// server failures degrade to sharedread.Bypass without failing reads.
func JSON[V any](c *Client, ttl time.Duration) sharedread.Copies[V] {
	if c == nil {
		return nil
	}
	return copies[V]{client: c, ttl: ttl}
}

func validTTL(ttl time.Duration) bool {
	return ttl >= time.Millisecond && ttl%time.Millisecond == 0
}

func (c copies[V]) Check(loadTimeout time.Duration) error {
	if !c.client.ready() {
		return sharedread.ErrConfig
	}
	if !validTTL(c.ttl) {
		return errors.Join(sharedread.ErrConfig, configuration.Field("TTL", configerr.Invalid))
	}
	if c.client.timeouts.Get >= loadTimeout {
		return errors.Join(sharedread.ErrConfig, configuration.Field("Get", configerr.Conflict))
	}
	return nil
}

func (c copies[V]) Get(parent context.Context, key string, validate func(V) error) (V, sharedread.Lookup) {
	var zero V
	if !c.client.ready() {
		return zero, sharedread.Bypass
	}
	if validate == nil {
		warn(parent, cmdGet, cacheSignal{outcome: outcomeError, cause: causeValidation})
		return zero, sharedread.Bypass
	}
	ctx, cancel := context.WithTimeout(parent, c.client.timeouts.Get)
	defer cancel()

	start := time.Now()
	data, err := c.client.raw.Get(ctx, key).Bytes()
	elapsed := time.Since(start)

	value, lookup, signal := decodeResult(data, err, validate)
	c.client.recordCommand(parent, cmdGet, elapsed, signal)
	return value, lookup
}

func decodeResult[V any](data []byte, err error, validate func(V) error) (V, sharedread.Lookup, cacheSignal) {
	var zero V
	switch {
	case errors.Is(err, goredis.Nil):
		return zero, sharedread.Refill, cacheSignal{outcome: outcomeMiss}
	case err != nil:
		return zero, sharedread.Bypass, commandOutcome(err)
	}

	decoded, decodeErr := decodeCopy[V](data)
	switch {
	case errors.Is(decodeErr, errCodecPanic):
		return zero, sharedread.Bypass, cacheSignal{outcome: outcomeError, cause: causeCodec}
	case decodeErr != nil:
		return zero, sharedread.Refill, cacheSignal{outcome: outcomeInvalid, cause: causeDecode}
	case validate(decoded) != nil:
		return zero, sharedread.Refill, cacheSignal{outcome: outcomeInvalid, cause: causeValidation}
	default:
		return decoded, sharedread.Hit, cacheSignal{outcome: outcomeHit}
	}
}

func decodeCopy[V any](data []byte) (decoded V, err error) {
	defer func() {
		if recover() != nil {
			var zero V
			decoded, err = zero, errCodecPanic
		}
	}()
	err = json.Unmarshal(data, &decoded, json.RejectUnknownMembers(true))
	return decoded, err
}

func encodeCopy[V any](value V) (data []byte, ok bool) {
	defer func() {
		if recover() != nil {
			data = nil
			ok = false
		}
	}()
	encoded, err := json.Marshal(value)
	return encoded, err == nil
}

func (c copies[V]) Set(parent context.Context, key string, value V) {
	if !c.client.ready() || !validTTL(c.ttl) || c.client.isStopping() || parent.Err() != nil {
		return
	}
	data, ok := encodeCopy(value)
	if !ok {
		warn(parent, cmdSet, cacheSignal{outcome: outcomeError, cause: causeCodec})
		return
	}

	ctx, cancel := context.WithTimeout(parent, c.client.timeouts.Write)
	defer cancel()
	start := time.Now()
	err := c.client.raw.Set(ctx, key, data, c.ttl).Err()
	c.client.recordCommand(parent, cmdSet, time.Since(start), commandOutcome(err))
}
