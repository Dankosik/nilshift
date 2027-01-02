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
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var configuration = configerr.New("valkeyview")

// Timeouts configures per-command deadlines for Valkey cache reads and fills.
type Timeouts struct {
	// Get bounds cache GET operations; must be positive and strictly less than Projection.LoadTimeout.
	Get time.Duration
	// Write bounds cache SET operations; must be positive.
	Write time.Duration
}

// Client manages a process-owned Valkey/Redis connection for fail-open shared
// read copies and tracks outage warning suppression.
type Client struct {
	raw          *goredis.Client
	timeouts     Timeouts
	stopping     <-chan struct{}
	lookupOutage atomic.Bool
}

// Attach connects a Valkey Client with default timeouts (120ms Get, 90ms Write)
// and registers cleanup on life. If cfg is nil, Attach returns (nil, nil) to
// disable remote copies while keeping source and participant limits active.
func Attach(life *proc.Scope, cfg *redis.Config) (*Client, error) {
	return AttachWithTimeouts(life, cfg, Timeouts{Get: 120 * time.Millisecond, Write: 90 * time.Millisecond})
}

// AttachWithTimeouts connects a Valkey Client using explicit command timeouts
// and registers cleanup on life. If cfg is nil, it returns (nil, nil).
func AttachWithTimeouts(life *proc.Scope, cfg *redis.Config, timeouts Timeouts) (*Client, error) {
	if cfg == nil {
		return nil, nil //nolint:nilnil // An omitted cache disables remote copies.
	}
	if timeouts.Get <= 0 {
		return nil, errors.Join(sharedread.ErrConfig, configuration.Field("Get", configerr.OutOfRange))
	}
	if timeouts.Write <= 0 {
		return nil, errors.Join(sharedread.ErrConfig, configuration.Field("Write", configerr.OutOfRange))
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

func (c copies[V]) Check(loadTimeout time.Duration) error {
	if c.client.raw == nil {
		return sharedread.ErrConfig
	}
	if c.ttl < time.Millisecond || c.ttl%time.Millisecond != 0 {
		return errors.Join(sharedread.ErrConfig, configuration.Field("TTL", configerr.Invalid))
	}
	if c.client.timeouts.Get >= loadTimeout {
		return errors.Join(sharedread.ErrConfig, configuration.Field("Get", configerr.Conflict))
	}
	return nil
}

func (c copies[V]) Get(parent context.Context, key string, validate func(V) error) (V, sharedread.Lookup) {
	ctx, cancel := context.WithTimeout(parent, c.client.timeouts.Get)
	defer cancel()

	start := time.Now()
	data, err := c.client.raw.Get(ctx, key).Bytes()
	elapsed := time.Since(start)

	value, lookup, signal := getResult(data, err, validate)
	c.client.recordCommand(parent, "get", elapsed, signal)
	return value, lookup
}

func getResult[V any](data []byte, err error, validate func(V) error) (value V, lookup sharedread.Lookup, signal cacheSignal) {
	switch {
	case errors.Is(err, goredis.Nil):
		return value, sharedread.Refill, cacheSignal{outcome: "miss"}
	case err != nil:
		return value, sharedread.Bypass, commandOutcome(err)
	}

	defer func() {
		if recover() != nil {
			lookup = sharedread.Bypass
			signal = cacheSignal{outcome: cacheError, cause: "codec"}
		}
	}()
	var decoded V
	if json.Unmarshal(data, &decoded, json.RejectUnknownMembers(true)) != nil {
		return value, sharedread.Refill, cacheSignal{outcome: cacheInvalid, cause: "decode"}
	}
	if validate(decoded) != nil {
		return value, sharedread.Refill, cacheSignal{outcome: cacheInvalid, cause: "validation"}
	}
	return decoded, sharedread.Hit, cacheSignal{outcome: "hit"}
}

func (c copies[V]) Set(parent context.Context, key string, value V) {
	ctx, cancel := context.WithTimeout(parent, c.client.timeouts.Write)
	defer cancel()
	defer func() {
		if recover() != nil {
			warn(parent, "set", cacheSignal{outcome: cacheError, cause: "codec"})
		}
	}()
	data, err := json.Marshal(value)
	if err != nil {
		warn(parent, "set", cacheSignal{outcome: cacheError, cause: "codec"})
		return
	}
	select {
	case <-c.client.stopping:
		return
	case <-ctx.Done():
		return
	default:
	}

	start := time.Now()
	err = c.client.raw.Set(ctx, key, data, c.ttl).Err()
	c.client.recordCommand(parent, "set", time.Since(start), commandOutcome(err))
}
