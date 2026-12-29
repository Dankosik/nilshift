package sharedread

import (
	"context"
	"net/url"
	"reflect"
	"strings"
	"time"

	"example.com/backend/internal/platform/service/configerr"
)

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

type Projection[K comparable, V any] struct {
	Name              string
	Participants      int
	LoadTimeout       time.Duration
	SharedKey         func(K) string
	AuthorizeDelivery func(context.Context, K) error
	Load              func(context.Context, K) (V, error)
	Validate          func(K, V) error
}

func (p Projection[K, V]) check() error {
	switch {
	case p.Name == "":
		return configuration.Field("Name", configerr.Required)
	case p.Participants <= 0:
		return configuration.Field("Participants", configerr.OutOfRange)
	case p.LoadTimeout <= 0:
		return configuration.Field("LoadTimeout", configerr.OutOfRange)
	case p.SharedKey == nil:
		return configuration.Field("SharedKey", configerr.Required)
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
