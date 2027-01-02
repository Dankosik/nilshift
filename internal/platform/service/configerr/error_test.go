package configerr_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
)

func TestValidationPreservesNonConfigurationFailures(t *testing.T) {
	for _, cause := range []error{configerr.ErrAssembly, context.Canceled, context.DeadlineExceeded} {
		err := configerr.Validation(fmt.Errorf("private: %w", cause))
		if !errors.Is(err, cause) || errors.Is(err, configerr.ErrInvalid) || err.Error() != cause.Error() || fmt.Sprintf("%#v", err) != cause.Error() {
			t.Errorf("validation changed category of %v: %v", cause, err)
		}
	}
}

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

func TestFilePreservesCauseAndOmitsPrivatePath(t *testing.T) {
	component := configerr.New("relay")
	if err := component.File("KeyFile", nil, nil); err != nil {
		t.Errorf("successful file load: %v", err)
	}
	invalid := errors.New("invalid contents")
	err := component.File("KeyFile", fmt.Errorf("/private/key: %w", invalid), invalid)
	if !errors.Is(err, invalid) || !errors.Is(err, component) || !errors.Is(err, configerr.ErrInvalid) ||
		fmt.Sprintf("%#v", err) != "configuration_invalid component=relay field=KeyFile reason=invalid" {
		t.Errorf("unexpected file error: %v", err)
	}
	nested := configerr.New("inner").Field("Other", configerr.Invalid)
	wrapped := component.File("CertFile", nested, nil)
	if !errors.Is(wrapped, nested) || wrapped.Error() != "configuration_invalid component=relay field=CertFile reason=unreadable" {
		t.Errorf("outer file error shadowed by inner issue: %v", wrapped)
	}
}

func TestFileReasonDistinguishesWrappedInvalidContent(t *testing.T) {
	invalid := errors.New("invalid contents")
	if got := configerr.FileReason(fmt.Errorf("private: %w", invalid), invalid); got != configerr.Invalid {
		t.Errorf("wrapped invalid contents: got %q, want invalid", got)
	}
	if got := configerr.FileReason(errors.New("invalid contents"), invalid); got != configerr.Unreadable {
		t.Errorf("unrelated file error: got %q, want unreadable", got)
	}
	if got := configerr.FileReason(nil, nil); got != configerr.Unreadable {
		t.Errorf("nil errors: got %q, want unreadable", got)
	}
	if got := configerr.FileReason(regfile.ErrNotRegular, nil); got != configerr.NotRegular {
		t.Errorf("not regular: got %q, want %q", got, configerr.NotRegular)
	}
	if got := configerr.FileReason(regfile.ErrTooLarge, nil); got != configerr.TooLarge {
		t.Errorf("too large: got %q, want %q", got, configerr.TooLarge)
	}
}
