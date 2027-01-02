package service_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service"
)

func TestListenerFailureRedactsCauseAndHandlesNil(t *testing.T) {
	t.Parallel()
	const canary = "private-socket-path-912"
	cause := errors.New(canary)

	if err := service.ListenerFailure(nil, nil); err != nil {
		t.Fatalf("ListenerFailure(nil, nil) = %v, want nil", err)
	}

	onlyCategory := service.ListenerFailure(service.ErrListen, nil)
	if _, joined := errors.AsType[interface {
		error
		Unwrap() []error
	}](onlyCategory); joined || !errors.Is(onlyCategory, service.ErrListen) || onlyCategory.Error() != "listen_failed" {
		t.Fatalf("ListenerFailure(ErrListen, nil) = %T (%v), want unwrapped ErrListen", onlyCategory, onlyCategory)
	}

	nilCategory := service.ListenerFailure(nil, cause)
	if !errors.Is(nilCategory, service.ErrServe) || !errors.Is(nilCategory, cause) || nilCategory.Error() != "serve_failed" {
		t.Fatalf("ListenerFailure(nil, cause) = %v", nilCategory)
	}
	if strings.Contains(fmt.Sprintf("%v %#v", nilCategory, nilCategory), canary) {
		t.Fatalf("ListenerFailure(nil, cause) leaked canary: %#v", nilCategory)
	}

	wrapped := service.ListenerFailure(service.ErrListen, cause)
	if !errors.Is(wrapped, service.ErrListen) || !errors.Is(wrapped, cause) ||
		wrapped.Error() != "listen_failed" || fmt.Sprintf("%#v", wrapped) != "listen_failed" {
		t.Fatalf("ListenerFailure(ErrListen, cause) = %v (%#v)", wrapped, wrapped)
	}
	if strings.Contains(fmt.Sprintf("%+v %#v", wrapped, wrapped), canary) {
		t.Fatalf("ListenerFailure leaked canary: %#v", wrapped)
	}
}
