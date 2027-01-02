package sharedread

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"golang.org/x/sync/singleflight"

	"example.com/backend/internal/platform/service/configerr"
)

// Lookup classifies the result of reading a remote cache copy in Copies.Get.
type Lookup uint8

const (
	// Bypass indicates a cache failure where the caller should read from the source without writing back.
	Bypass Lookup = iota
	// Refill indicates a cache miss or invalid entry where a valid source load may repopulate the cache.
	Refill
	// Hit indicates a valid cached copy was returned and no source load is needed.
	Hit
)

// Copies abstracts an optional fail-open remote cache layer for View.
type Copies[V any] interface {
	// Check validates cache settings (such as TTL and Get timeout) against the view's loadTimeout.
	Check(loadTimeout time.Duration) error
	// Get retrieves and validates a cached copy for key, returning Hit, Refill, or Bypass.
	Get(ctx context.Context, key string, validate func(V) error) (V, Lookup)
	// Set best-effort writes a validated value for key to the cache unless shutting down.
	Set(ctx context.Context, key string, value V)
}

var errSharedReadFailed = errors.New("shared read failed")

// View serves bounded, singleflight-coalesced reads for a Projection over an
// authoritative Source and optional remote Copies. Safe for concurrent use.
// A nil or zero-value View fails closed with ErrUnavailable.
type View[K comparable, V any] struct {
	source       *Source
	projection   Projection[K, V]
	participants chan struct{}
	group        singleflight.Group
	copies       Copies[V]
}

// New validates source, p (including deep immutability of K and V), and
// optional copies (may be nil to run without remote caching) and returns a View.
func New[K comparable, V any](source *Source, p Projection[K, V], copies Copies[V]) (*View[K, V], error) {
	if !source.valid() {
		return nil, errors.Join(ErrConfig, configuration.Field("Source", configerr.Invalid))
	}
	if err := p.check(); err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	if copies != nil {
		if err := copies.Check(p.LoadTimeout); err != nil {
			return nil, err
		}
	}
	return &View[K, V]{
		source:       source,
		projection:   p,
		participants: make(chan struct{}, p.Participants),
		copies:       copies,
	}, nil
}

// Get returns the projected value for key, enforcing participant admission
// before coalescing concurrent lookups via singleflight. If ctx cancels while
// waiting, Get returns ctx.Err() immediately while keeping its participant slot
// reserved until the shared load completes. Before returning a value, Get
// rechecks ctx and Projection.AuthorizeDelivery for every caller. Empty keys or
// non-injective KeyParts collisions fail closed with ErrConfig, and panics
// during lookup are isolated into an error so coalesced callers never hang.
func (v *View[K, V]) Get(ctx context.Context, key K) (V, error) {
	var zero V
	if !v.ready() {
		return zero, ErrUnavailable
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if !v.admit(ctx) {
		return zero, ErrUnavailable
	}
	detached := false
	defer func() {
		if !detached {
			v.finish()
		}
	}()

	count(ctx, v.projection.Name, eventReader)
	sharedKey := Key(v.projection.KeyParts(key)...)
	if sharedKey == "" {
		return zero, ErrConfig
	}
	done := v.group.DoChan(sharedKey, func() (any, error) {
		value, err := v.lookup(sharedKey, key)
		return loaded[K, V]{key: key, value: value}, err
	})
	select {
	case <-ctx.Done():
		detached = true
		go func() {
			<-done
			v.finish()
		}()
		count(ctx, v.projection.Name, eventCanceled)
		return zero, ctx.Err()
	case result := <-done:
		return v.deliver(ctx, key, result)
	}
}

func (v *View[K, V]) ready() bool {
	return v != nil && v.participants != nil
}

func (v *View[K, V]) admit(ctx context.Context) bool {
	if !v.source.begin() {
		return false
	}
	select {
	case v.participants <- struct{}{}:
		return true
	default:
		v.source.end()
		count(ctx, v.projection.Name, eventViewRejected)
		return false
	}
}

func (v *View[K, V]) finish() {
	<-v.participants
	v.source.end()
}

type loaded[K, V any] struct {
	key   K
	value V
}

func (v *View[K, V]) authorizeDelivery(ctx context.Context, key K) error {
	if err := ctx.Err(); err != nil {
		count(ctx, v.projection.Name, eventCanceled)
		return err
	}
	accessErr := v.projection.AuthorizeDelivery(ctx, key)
	if err := ctx.Err(); err != nil {
		count(ctx, v.projection.Name, eventCanceled)
		return err
	}
	return accessErr
}

func (v *View[K, V]) deliver(ctx context.Context, key K, result singleflight.Result) (V, error) {
	var zero V
	if err := v.authorizeDelivery(ctx, key); err != nil {
		return zero, err
	}

	read, ok := result.Val.(loaded[K, V])
	if !ok {
		return zero, ErrUnavailable
	}
	if read.key != key {
		return zero, ErrConfig
	}
	if result.Err != nil {
		return zero, result.Err
	}
	return read.value, nil
}

func (v *View[K, V]) lookup(sharedKey string, key K) (result V, err error) {
	var zero V
	p := v.projection
	defer func() {
		if recover() != nil {
			slog.Error("shared read", slog.String("view", p.Name), slog.String("outcome", "panic"))
			result, err = zero, errSharedReadFailed
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), p.LoadTimeout)
	defer cancel()

	refill := false
	if v.copies != nil {
		cached, status := v.copies.Get(ctx, sharedKey, func(value V) error {
			return p.Validate(key, value)
		})
		if status == Hit {
			return cached, nil
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		refill = status == Refill
	}

	value, err := v.readSource(ctx, key)
	if err != nil {
		return zero, err
	}
	if err := p.Validate(key, value); err != nil {
		return zero, err
	}
	if refill && ctx.Err() == nil && v.source.allowsCacheWrites() {
		v.copies.Set(ctx, sharedKey, value)
	}
	return value, nil
}

func (v *View[K, V]) readSource(ctx context.Context, key K) (V, error) {
	if !v.source.acquireSlot() {
		count(ctx, v.projection.Name, eventSourceRejected)
		var zero V
		return zero, ErrUnavailable
	}
	defer v.source.releaseSlot()
	count(ctx, v.projection.Name, eventSource)
	return v.projection.Load(ctx, key)
}
