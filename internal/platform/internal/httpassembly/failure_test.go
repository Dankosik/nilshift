package httpassembly

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/web"
)

func TestFailureRedactsJoinedServerErrors(t *testing.T) {
	private := errors.New("private-canary")
	if got := failure(errors.Join(web.ErrServe, private)); got != "serve_failed" {
		t.Errorf("serve failure = %q", got)
	}
	if got := failure(errors.Join(web.ErrServe, web.ErrDrainTimeout, context.DeadlineExceeded, private)); got != "http_drain_timeout" {
		t.Errorf("drain failure = %q", got)
	}
}
