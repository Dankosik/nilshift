package httpassembly

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
)

func TestFailureRedactsJoinedServerErrors(t *testing.T) {
	private := errors.New("private-canary")
	if got := Failure(proc.StartupResult(errors.Join(web.ErrListen, private), errors.Join(proc.ErrCleanup, private))); got != "listen_failed cleanup=cleanup_failed" {
		t.Errorf("startup failure = %q", got)
	}
	if got := Failure(errors.Join(web.ErrServe, private)); got != "serve_failed" {
		t.Errorf("serve failure = %q", got)
	}
	if got := Failure(errors.Join(web.ErrServe, web.ErrDrainTimeout, context.DeadlineExceeded, private)); got != "http_drain_timeout" {
		t.Errorf("drain failure = %q", got)
	}
	if got := Failure(errors.Join(context.DeadlineExceeded, private)); got != "startup_timeout" {
		t.Errorf("startup timeout = %q", got)
	}
	if got := Failure(errors.Join(context.Canceled, private)); got != "startup_canceled" {
		t.Errorf("startup canceled = %q", got)
	}
	if got := Failure(proc.StartupResult(errors.Join(context.DeadlineExceeded, private), errors.Join(proc.ErrCleanupTimeout, context.DeadlineExceeded, private))); got != "startup_timeout cleanup=cleanup_timeout" {
		t.Errorf("startup+cleanup timeout = %q", got)
	}
}
