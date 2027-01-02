package proc_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

type privateDetailError struct{ secret string }

func (e privateDetailError) Error() string { return e.secret }

func TestServerStartupCause(t *testing.T) {
	cfgErr := configerr.New("api").Field("ListenOn", configerr.Invalid)
	for _, tc := range []struct {
		name   string
		err    error
		want   string
		wantOK bool
	}{
		{"config_precedes_listen_and_assembly", errors.Join(service.ErrListen, proc.ErrAssembly, cfgErr), "configuration_invalid component=api field=ListenOn reason=invalid", true},
		{"listen_precedes_assembly_and_canceled", errors.Join(context.Canceled, proc.ErrAssembly, service.ErrListen), "listen_failed", true},
		{"trust_precedes_assembly", errors.Join(proc.ErrAssembly, service.ErrTrust), "trust_unavailable", true},
		{"assembly_precedes_registration_and_canceled", errors.Join(context.Canceled, proc.ErrRegistration, proc.ErrAssembly), "assembly_failed", true},
		{"registration_precedes_deadline", errors.Join(context.DeadlineExceeded, proc.ErrRegistration), proc.ErrRegistration.Error(), true},
		{"canceled_precedes_deadline", errors.Join(context.DeadlineExceeded, context.Canceled), "startup_canceled", true},
		{"deadline", context.DeadlineExceeded, "startup_timeout", true},
		{"unknown", errors.New("private-canary"), "", false},
		{"nil", nil, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := proc.ServerStartupCause(tc.err)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("ServerStartupCause(%v) = (%q, %t), want (%q, %t)", tc.err, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestStartupErrorRedactsGoStringAndHandlesNil(t *testing.T) {
	const primaryCanary = "primary-secret-canary-801"
	const cleanupCanary = "cleanup-secret-canary-802"
	err := proc.StartupResult(privateDetailError{secret: primaryCanary}, privateDetailError{secret: cleanupCanary})
	if err.Error() != "startup and cleanup failed" || fmt.Sprintf("%#v", err) != "startup and cleanup failed" {
		t.Fatalf("StartupError formatting = %q / %#v", err.Error(), err)
	}
	if strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-canary") {
		t.Fatalf("StartupError leaked secret: %#v", err)
	}
	var nilErr *proc.StartupError
	if nilErr.Unwrap() != nil || nilErr.Error() != "startup and cleanup failed" || fmt.Sprintf("%#v", nilErr) != "startup and cleanup failed" {
		t.Fatalf("nil StartupError behaved unexpectedly: %#v", nilErr)
	}
}

func TestFormatFailureAndResultEdgeCases(t *testing.T) {
	var classify func(error) (string, string)
	classify = func(err error) (string, string) {
		if failure, ok := errors.AsType[*proc.StartupError](err); ok && failure != nil {
			_, primary := classify(failure.Primary)
			return "startup", primary
		}
		if errors.Is(err, proc.ErrCleanupTimeout) {
			return "shutdown", "cleanup_timeout"
		}
		if errors.Is(err, service.ErrListen) {
			return "startup", "listen_failed"
		}
		return "startup", "unknown"
	}

	plain := proc.FormatFailure(service.ErrListen, classify)
	if plain != "phase=startup outcome=failed cause=listen_failed" {
		t.Fatalf("plain FormatFailure = %q", plain)
	}
	both := proc.FormatFailure(proc.StartupResult(service.ErrListen, proc.ErrCleanupTimeout), classify)
	if both != "phase=startup outcome=failed cause=listen_failed cleanup=cleanup_timeout" {
		t.Fatalf("startup+cleanup FormatFailure = %q", both)
	}
	partial := proc.FormatFailure(&proc.StartupError{Primary: service.ErrListen}, classify)
	if partial != "phase=startup outcome=failed cause=listen_failed" {
		t.Fatalf("nil-cleanup FormatFailure = %q", partial)
	}
	var nilStartup *proc.StartupError
	typedNil := proc.FormatFailure(nilStartup, classify)
	if typedNil != "phase=startup outcome=failed cause=unknown" {
		t.Fatalf("typed-nil FormatFailure = %q", typedNil)
	}
	if nilClassifier := proc.FormatFailure(service.ErrListen, nil); nilClassifier != "phase=startup outcome=failed cause=assembly_failed" {
		t.Fatalf("nil-classifier FormatFailure = %q", nilClassifier)
	}

	serve := errors.New("serve")
	cleanup := errors.New("cleanup")
	got := proc.ServerResult(serve, nil, serve)
	if _, joined := errors.AsType[interface {
		error
		Unwrap() []error
	}](got); joined || !errors.Is(got, serve) {
		t.Fatalf("ServerResult(serve, nil, serve) = %T (%v), want unwrapped serve error", got, got)
	}
	gotCleanup := proc.ServerResult(nil, cleanup, nil)
	if _, joined := errors.AsType[interface {
		error
		Unwrap() []error
	}](gotCleanup); joined || !errors.Is(gotCleanup, cleanup) {
		t.Fatalf("ServerResult(nil, cleanup, nil) = %T (%v), want unwrapped cleanup error", gotCleanup, gotCleanup)
	}
	if err := proc.CheckStartup(nil, nil); !errors.Is(err, proc.ErrAssembly) { //nolint:staticcheck // SA1012: verify nil context fails closed
		t.Fatalf("CheckStartup(nil, nil) = %v, want ErrAssembly", err)
	}
	if err := proc.CheckStartup(nil, serve); !errors.Is(err, serve) || !errors.Is(err, proc.ErrAssembly) { //nolint:staticcheck // SA1012: verify nil context fails closed
		t.Fatalf("CheckStartup(nil, serve) = %v, want serve and ErrAssembly", err)
	}
}
