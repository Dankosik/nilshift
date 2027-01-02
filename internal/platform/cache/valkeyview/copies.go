package valkeyview

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/service/configerr"
)

var errCodecPanic = errors.New("codec panic")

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
