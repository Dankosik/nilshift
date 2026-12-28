package valkeyview

import (
	"context"
	"encoding/json/v2"
	"errors"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/sharedread"
)

var configuration = configerr.New("valkeyview")

type Timeouts struct {
	Get   time.Duration
	Write time.Duration
}

type Client struct {
	raw          *goredis.Client
	timeouts     Timeouts
	stopping     <-chan struct{}
	lookupFailed atomic.Bool
}

func Attach(life *proc.Scope, cfg *redis.Config) (*Client, error) {
	return AttachWithTimeouts(life, cfg, Timeouts{Get: 120 * time.Millisecond, Write: 90 * time.Millisecond})
}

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
	*Client
	ttl time.Duration
}

func JSON[V any](c *Client, ttl time.Duration) sharedread.Copies[V] {
	if c == nil {
		return nil
	}
	return copies[V]{c, ttl}
}

func (c copies[V]) Check(loadTimeout time.Duration) error {
	if c.raw == nil {
		return sharedread.ErrConfig
	}
	if c.ttl < time.Millisecond || c.ttl%time.Millisecond != 0 {
		return errors.Join(sharedread.ErrConfig, configuration.Field("TTL", configerr.Invalid))
	}
	if c.timeouts.Get >= loadTimeout {
		return errors.Join(sharedread.ErrConfig, configuration.Field("Get", configerr.Conflict))
	}
	return nil
}

func (c copies[V]) Get(parent context.Context, raw string, validate func(V) error) (value V, lookup sharedread.Lookup) {
	ctx, cancel := context.WithTimeout(parent, c.timeouts.Get)
	defer cancel()
	start := time.Now()
	data, err := c.raw.Get(ctx, raw).Bytes()
	elapsed := time.Since(start)
	switch {
	case errors.Is(err, goredis.Nil):
		c.recordCommand(parent, "get", elapsed, cacheSignal{outcome: "miss"})
		return value, sharedread.Refill
	case err != nil:
		c.recordCommand(parent, "get", elapsed, commandOutcome(err))
		return value, sharedread.Bypass
	}
	defer func() {
		if recover() != nil {
			c.recordCommand(parent, "get", elapsed, cacheSignal{outcome: cacheError, cause: "codec"})
			lookup = sharedread.Bypass
		}
	}()
	var decoded V
	if json.Unmarshal(data, &decoded, json.RejectUnknownMembers(true)) != nil {
		c.recordCommand(parent, "get", elapsed, cacheSignal{outcome: cacheInvalid, cause: "decode"})
		return value, sharedread.Refill
	}
	if validate(decoded) != nil {
		c.recordCommand(parent, "get", elapsed, cacheSignal{outcome: cacheInvalid, cause: "validation"})
		return value, sharedread.Refill
	}
	c.recordCommand(parent, "get", elapsed, cacheSignal{outcome: "hit"})
	return decoded, sharedread.Hit
}

func (c *Client) writable(ctx context.Context) bool {
	select {
	case <-c.stopping:
		return false
	default:
		return ctx.Err() == nil
	}
}

func (c copies[V]) Set(parent context.Context, raw string, value V) {
	ctx, cancel := context.WithTimeout(parent, c.timeouts.Write)
	defer cancel()
	start := time.Now()
	defer func() {
		if recover() != nil {
			c.recordCommand(parent, "set", time.Since(start), cacheSignal{outcome: cacheError, cause: "codec"})
		}
	}()
	data, err := json.Marshal(value)
	if err != nil {
		c.recordCommand(parent, "set", time.Since(start), cacheSignal{outcome: cacheError, cause: "codec"})
		return
	}
	if !c.writable(ctx) {
		return
	}
	start = time.Now()
	err = c.raw.Set(ctx, raw, data, c.ttl).Err()
	c.recordCommand(parent, "set", time.Since(start), commandOutcome(err))
}
