package sharedread

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"golang.org/x/sync/singleflight"

	"example.com/backend/internal/platform/service/configerr"
)

type Lookup uint8

const (
	Bypass Lookup = iota
	Refill
	Hit
)

type Copies[V any] interface {
	Check(loadTimeout time.Duration) error
	Get(context.Context, string, func(V) error) (V, Lookup)
	Set(context.Context, string, V)
}

type View[K comparable, V any] struct {
	source       *Source
	projection   Projection[K, V]
	participants chan struct{}
	group        singleflight.Group
	copies       Copies[V]
}

func New[K comparable, V any](source *Source, p Projection[K, V], copies Copies[V]) (*View[K, V], error) {
	if source == nil || source.slots == nil {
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

func (v *View[K, V]) Get(ctx context.Context, key K) (V, error) {
	var zero V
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

	count(ctx, v.projection.Name, "reader")
	sharedKey := Key(v.projection.KeyParts(key)...)
	if sharedKey == "" {
		return zero, ErrConfig
	}
	done := v.group.DoChan(sharedKey, func() (any, error) {
		value, err := v.lookup(sharedKey, key)
		return loaded[K, V]{key, value}, err
	})
	select {
	case <-ctx.Done():
		detached = true
		go func() {
			<-done
			v.finish()
		}()
		count(ctx, v.projection.Name, "canceled")
		return zero, ctx.Err()
	case result := <-done:
		return v.deliver(ctx, key, result)
	}
}

func (v *View[K, V]) admit(ctx context.Context) bool {
	if v == nil || v.source == nil || !v.source.begin() {
		return false
	}
	select {
	case v.participants <- struct{}{}:
		return true
	default:
		v.source.users.Done()
		count(ctx, v.projection.Name, "view_rejected")
		return false
	}
}

func (v *View[K, V]) finish() {
	<-v.participants
	v.source.users.Done()
}

type loaded[K, V any] struct {
	key   K
	value V
}

func (v *View[K, V]) deliver(ctx context.Context, key K, result singleflight.Result) (V, error) {
	var zero V
	var accessErr error
	if ctx.Err() == nil {
		accessErr = v.projection.AuthorizeDelivery(ctx, key)
	}
	if err := ctx.Err(); err != nil {
		count(ctx, v.projection.Name, "canceled")
		return zero, err
	}
	if accessErr != nil {
		return zero, accessErr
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
	p := v.projection
	defer func() {
		if recover() != nil {
			slog.Error("shared read", slog.String("view", p.Name), slog.String("outcome", "panic"))
			err = errors.New("shared read failed")
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), p.LoadTimeout)
	defer cancel()

	refill := false
	if v.copies != nil {
		cached, lookup := v.copies.Get(ctx, sharedKey, func(value V) error {
			return p.Validate(key, value)
		})
		if lookup == Hit {
			return cached, nil
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
		refill = lookup == Refill
	}

	value, err := v.readSource(ctx, key)
	if err != nil {
		return result, err
	}
	if err := p.Validate(key, value); err != nil {
		return result, err
	}
	if refill && ctx.Err() == nil && v.source.allowsCacheWrites() {
		v.copies.Set(ctx, sharedKey, value)
	}
	return value, nil
}

func (v *View[K, V]) readSource(ctx context.Context, key K) (V, error) {
	select {
	case v.source.slots <- struct{}{}:
		defer func() { <-v.source.slots }()
	default:
		count(ctx, v.projection.Name, "source_rejected")
		var zero V
		return zero, ErrUnavailable
	}
	count(ctx, v.projection.Name, "source")
	return v.projection.Load(ctx, key)
}
