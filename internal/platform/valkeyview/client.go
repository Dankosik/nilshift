package valkeyview

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/sharedread"
)

type Client struct {
	raw        *goredis.Client
	get, write time.Duration
	stopping   <-chan struct{}
}

func Attach(life *proc.Scope, cfg *redis.Config, getTimeout, writeTimeout time.Duration) (*Client, error) {
	if cfg == nil {
		return nil, nil //nolint:nilnil // An omitted cache disables remote copies.
	}
	if getTimeout <= 0 || writeTimeout <= 0 {
		return nil, sharedread.ErrConfig
	}
	raw, err := redis.NewClient(*cfg)
	if err != nil {
		return nil, err
	}
	if err := life.OnClose(func(context.Context) error { return raw.Close() }); err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	return &Client{raw: raw, get: getTimeout, write: writeTimeout, stopping: life.Stopping()}, nil
}

func (c *Client) Raw() *goredis.Client { return c.raw }

type copies[K, V any] struct {
	*Client
	ttl time.Duration
}

func JSON[K, V any](c *Client, ttl time.Duration) sharedread.Copies[K, V] {
	if c == nil {
		return nil
	}
	return copies[K, V]{c, ttl}
}

func (c copies[K, V]) Check() error {
	if c.raw == nil || c.ttl < time.Millisecond || c.ttl%time.Millisecond != 0 {
		return sharedread.ErrConfig
	}
	return nil
}

func (c copies[K, V]) Get(parent context.Context, raw string, key K, validate func(K, V) error) (value V, lookup sharedread.Lookup) {
	ctx, cancel := context.WithTimeout(parent, c.get)
	defer cancel()
	start := time.Now()
	data, err := c.raw.Get(ctx, raw).Bytes()
	elapsed := time.Since(start)
	switch {
	case errors.Is(err, goredis.Nil):
		recordCommand(parent, "get", elapsed, cacheSignal{outcome: "miss"})
		return value, sharedread.Refill
	case err != nil:
		recordCommand(parent, "get", elapsed, commandOutcome(err))
		return value, sharedread.Bypass
	}
	defer func() {
		if recover() != nil {
			recordCommand(parent, "get", elapsed, cacheSignal{outcome: cacheError, cause: "codec"})
			var zero V
			value, lookup = zero, sharedread.Bypass
		}
	}()
	if json.Unmarshal(data, &value, json.RejectUnknownMembers(true)) != nil || validate(key, value) != nil {
		recordCommand(parent, "get", elapsed, cacheSignal{outcome: cacheInvalid})
		var zero V
		return zero, sharedread.Refill
	}
	recordCommand(parent, "get", elapsed, cacheSignal{outcome: "hit"})
	return value, sharedread.Hit
}

func (c *Client) writable(ctx context.Context) bool {
	select {
	case <-c.stopping:
		return false
	default:
		return ctx.Err() == nil
	}
}

func (c copies[K, V]) Set(parent context.Context, raw string, value V) {
	ctx, cancel := context.WithTimeout(parent, c.write)
	defer cancel()
	start := time.Now()
	defer func() {
		if recover() != nil {
			recordCommand(parent, "set", time.Since(start), cacheSignal{outcome: cacheError, cause: "codec"})
		}
	}()
	data, err := json.Marshal(value)
	if err != nil {
		recordCommand(parent, "set", time.Since(start), cacheSignal{outcome: cacheError, cause: "codec"})
		return
	}
	if !c.writable(ctx) {
		return
	}
	start = time.Now()
	err = c.raw.Set(ctx, raw, data, c.ttl).Err()
	recordCommand(parent, "set", time.Since(start), commandOutcome(err))
}

func (c *Client) Delete(parent context.Context, raw string) {
	if c == nil || c.raw == nil || raw == "" || !c.writable(parent) {
		return
	}
	ctx, cancel := context.WithTimeout(parent, c.write)
	defer cancel()
	start := time.Now()
	err := c.raw.Del(ctx, raw).Err()
	recordCommand(parent, "del", time.Since(start), commandOutcome(err))
}

func Invalidator[K any](client *Client, key func(K) string) func(context.Context, K) {
	return func(ctx context.Context, id K) {
		if client != nil && key != nil {
			client.Delete(ctx, key(id))
		}
	}
}
