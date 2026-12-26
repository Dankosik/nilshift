package configerr_test

import (
	"errors"
	"fmt"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
)

func TestDetailsRequireTypedMetadata(t *testing.T) {
	component := configerr.New("relay")
	err := component.Field("PasswordFile", configerr.Unreadable)
	wrapped := fmt.Errorf("private path /secret/password: %w", err)
	joined := errors.Join(configerr.New("worker"), wrapped, errors.New("private cleanup"))
	if !errors.Is(joined, configerr.ErrInvalid) || !errors.Is(joined, component) || errors.Is(joined, configerr.New("other")) {
		t.Fatal("wrapping lost the component identity")
	}
	d, ok := configerr.Details(joined)
	if !ok || d.String() != "configuration_invalid component=relay field=PasswordFile reason=unreadable" {
		t.Fatalf("unexpected diagnostic %q", d)
	}
	for _, other := range []error{nil, errors.New(err.Error()), errors.New("private")} {
		if _, ok := configerr.Details(other); ok {
			t.Fatalf("unexpected metadata for %T", other)
		}
	}
}
