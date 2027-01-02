package sharedread

import (
	"context"
	"net/url"
	"reflect"
	"strings"
	"time"

	"example.com/backend/internal/platform/service/configerr"
)

// Key encodes parts into an unambiguous colon-separated cache key by
// query-escaping each segment.
func Key(parts ...string) string {
	var key strings.Builder
	for i, part := range parts {
		if i > 0 {
			key.WriteByte(':')
		}
		key.WriteString(url.QueryEscape(part))
	}
	return key.String()
}

// Projection defines a shared, immutable read view for key type K and value
// type V. Both K and V must be deeply immutable value types (no pointers,
// slices, maps, interfaces, funcs, or chans) so coalesced results can be shared
// safely across concurrent callers.
type Projection[K comparable, V any] struct {
	// Name identifies the view in metrics and logs.
	Name string
	// Participants bounds total concurrent readers in View.Get (including detached waits after caller cancellation).
	Participants int
	// LoadTimeout bounds each singleflight cache lookup + source load + cache write cycle.
	LoadTimeout time.Duration
	// KeyParts maps a typed key K to segments joined by Key; must be injective so distinct keys do not collide.
	KeyParts func(K) []string
	// AuthorizeDelivery rechecks caller entitlement on ctx before returning any cached or freshly loaded value.
	AuthorizeDelivery func(context.Context, K) error
	// Load fetches the authoritative value V for K under a detached LoadTimeout context.
	Load func(context.Context, K) (V, error)
	// Validate verifies consistency of a cached or loaded value V for K before delivery or caching.
	Validate func(K, V) error
}

func (p Projection[K, V]) check() error {
	switch {
	case strings.TrimSpace(p.Name) == "":
		return configuration.Field("Name", configerr.Required)
	case p.Participants <= 0:
		return configuration.Field("Participants", configerr.OutOfRange)
	case p.LoadTimeout <= 0:
		return configuration.Field("LoadTimeout", configerr.OutOfRange)
	case p.KeyParts == nil:
		return configuration.Field("KeyParts", configerr.Required)
	case p.AuthorizeDelivery == nil:
		return configuration.Field("AuthorizeDelivery", configerr.Required)
	case p.Load == nil:
		return configuration.Field("Load", configerr.Required)
	case p.Validate == nil:
		return configuration.Field("Validate", configerr.Required)
	case !immutable(reflect.TypeFor[K]()):
		return configuration.Field("KeyType", configerr.Unsupported)
	case !immutable(reflect.TypeFor[V]()):
		return configuration.Field("ValueType", configerr.Unsupported)
	}
	return nil
}

func immutable(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128,
		reflect.String:
		return true
	case reflect.Array:
		return immutable(t.Elem())
	case reflect.Struct:
		for field := range t.Fields() {
			if !immutable(field.Type) {
				return false
			}
		}
		return true
	default:
		return false
	}
}
