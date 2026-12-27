package sharedread

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"time"

	"golang.org/x/sync/singleflight"

	"example.com/backend/internal/platform/service/configerr"
)

type Projection[K, V any] struct {
	Name              string
	Participants      int
	LoadTimeout       time.Duration
	SharedKey         func(K) string
	AuthorizeDelivery func(context.Context, K) error
	Load              func(context.Context, K) (V, error)
	Validate          func(K, V) error
}

type Lookup uint8

const (
	Bypass Lookup = iota
	Refill
	Hit
)

type Copies[V any] interface {
	Check() error
	Get(context.Context, string, func(V) error) (V, Lookup)
	Set(context.Context, string, V)
	Delete(context.Context, string)
}

type View[K, V any] struct {
	source       *Source
	projection   Projection[K, V]
	participants chan struct{}
	group        singleflight.Group
	copies       Copies[V]
}

func New[K, V any](source *Source, p Projection[K, V], copies Copies[V]) (*View[K, V], error) {
	switch {
	case source == nil || source.slots == nil:
		return nil, errors.Join(ErrConfig, configuration.Field("Source", configerr.Invalid))
	case p.Name == "":
		return nil, errors.Join(ErrConfig, configuration.Field("Name", configerr.Required))
	case p.Participants <= 0:
		return nil, errors.Join(ErrConfig, configuration.Field("Participants", configerr.OutOfRange))
	case p.LoadTimeout <= 0:
		return nil, errors.Join(ErrConfig, configuration.Field("LoadTimeout", configerr.OutOfRange))
	case p.SharedKey == nil:
		return nil, errors.Join(ErrConfig, configuration.Field("SharedKey", configerr.Required))
	case p.AuthorizeDelivery == nil:
		return nil, errors.Join(ErrConfig, configuration.Field("AuthorizeDelivery", configerr.Required))
	case p.Load == nil:
		return nil, errors.Join(ErrConfig, configuration.Field("Load", configerr.Required))
	case p.Validate == nil:
		return nil, errors.Join(ErrConfig, configuration.Field("Validate", configerr.Required))
	case !immutable(reflect.TypeFor[K]()):
		return nil, errors.Join(ErrConfig, configuration.Field("KeyType", configerr.Unsupported))
	case !immutable(reflect.TypeFor[V]()):
		return nil, errors.Join(ErrConfig, configuration.Field("ValueType", configerr.Unsupported))
	}
	if copies != nil {
		if err := copies.Check(); err != nil {
			return nil, err
		}
	}
	return &View[K, V]{source: source, projection: p, participants: make(chan struct{}, p.Participants), copies: copies}, nil
}

func immutable(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Array:
		return immutable(t.Elem())
	case reflect.Struct:
		for field := range t.Fields() {
			if !immutable(field.Type) {
				return false
			}
		}
		return true
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		return false
	default:
		return true
	}
}

func (v *View[K, V]) Get(ctx context.Context, key K) (V, error) {
	var zero V
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if v == nil || v.source == nil || !v.source.begin() {
		return zero, ErrUnavailable
	}
	p := v.projection
	select {
	case v.participants <- struct{}{}:
	default:
		v.source.users.Done()
		reject(ctx, p.Name, "view_rejected")
		return zero, ErrUnavailable
	}
	detached := false
	defer func() {
		if !detached {
			v.finish(ctx)
		}
	}()
	active(ctx, p.Name, "participant", 1)
	count(ctx, p.Name, "reader")
	if v.copies == nil {
		count(ctx, p.Name, "disabled")
	}
	raw := p.SharedKey(key)
	if raw == "" {
		return zero, ErrConfig
	}
	ch := v.load(raw, key) //nolint:contextcheck // Shared work has its own deadline and never inherits reader values.
	var res singleflight.Result
	select {
	case <-ctx.Done():
		detached = true
		go v.receive(ch) //nolint:contextcheck // A canceled reader must release its context before shared work ends.
	case res = <-ch:
	}
	if access := v.authorizeDelivery(ctx, key); access != nil {
		return zero, access
	}
	if res.Err != nil {
		return zero, res.Err
	}
	value, ok := res.Val.(V)
	if !ok {
		return zero, ErrUnavailable
	}
	return value, nil
}

func (v *View[K, V]) authorizeDelivery(ctx context.Context, key K) error {
	canceled := ctx.Err()
	var access error
	if canceled == nil {
		access = v.projection.AuthorizeDelivery(ctx, key)
		canceled = ctx.Err()
	}
	if canceled != nil {
		count(ctx, v.projection.Name, "canceled")
		return canceled
	}
	return access
}

func (v *View[K, V]) receive(ch <-chan singleflight.Result) {
	<-ch
	v.finish(context.Background())
}

func (v *View[K, V]) finish(ctx context.Context) {
	active(ctx, v.projection.Name, "participant", -1)
	<-v.participants
	v.source.users.Done()
}

func (v *View[K, V]) load(raw string, key K) <-chan singleflight.Result {
	return v.group.DoChan(raw, func() (result any, err error) {
		p := v.projection
		defer func() {
			if recover() != nil {
				slog.Error("shared read", slog.String("view", p.Name), slog.String("outcome", "panic"))
				result, err = nil, errors.New("shared read failed")
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), p.LoadTimeout)
		defer cancel()
		disposition := Bypass
		if v.copies != nil {
			var cached V
			cached, disposition = v.copies.Get(ctx, raw, func(value V) error {
				return p.Validate(key, value)
			})
			if disposition == Hit {
				return cached, nil
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		count(ctx, p.Name, "load")
		active(ctx, p.Name, "load", 1)
		defer active(ctx, p.Name, "load", -1)
		value, err := v.read(ctx, key)
		if err != nil {
			return nil, err
		}
		if err := p.Validate(key, value); err != nil {
			return nil, err
		}
		if disposition == Refill && ctx.Err() == nil && v.source.allowsCacheWrites() {
			v.copies.Set(ctx, raw, value)
		}
		return value, nil
	})
}

func (v *View[K, V]) read(ctx context.Context, key K) (V, error) {
	select {
	case v.source.slots <- struct{}{}:
		defer func() { <-v.source.slots }()
	default:
		reject(ctx, v.projection.Name, "source_rejected")
		var zero V
		return zero, ErrUnavailable
	}
	count(ctx, v.projection.Name, "source")
	return v.projection.Load(ctx, key)
}

func (v *View[K, V]) Invalidate(ctx context.Context, key K) {
	if v == nil || v.copies == nil || ctx.Err() != nil || !v.source.begin() {
		return
	}
	defer v.source.users.Done()
	if raw := v.projection.SharedKey(key); raw != "" && v.source.allowsCacheWrites() {
		v.copies.Delete(ctx, raw)
	}
}
