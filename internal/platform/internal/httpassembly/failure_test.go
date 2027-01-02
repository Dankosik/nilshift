package httpassembly_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestFailureRedactsJoinedServerErrors(t *testing.T) {
	t.Parallel()
	private := errors.New("private-canary")
	cfgErr := configerr.New("provider").Field("CAFile", configerr.Invalid)
	var nilStartup *proc.StartupError

	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"canceled_startup", errors.Join(context.Canceled, private), "startup_canceled"},
		{"expired_startup_with_cleanup_timeout", proc.StartupResult(context.DeadlineExceeded, errors.Join(proc.ErrCleanupTimeout, private)), "startup_timeout cleanup=cleanup_timeout"},
		{"listen_with_cleanup_failed", proc.StartupResult(errors.Join(web.ErrListen, private), errors.Join(proc.ErrCleanup, private)), "listen_failed cleanup=cleanup_failed"},
		{"partial_startup_without_cleanup", &proc.StartupError{Primary: web.ErrListen}, "listen_failed"},
		{"typed_nil_startup_error", nilStartup, "unexpected_error"},
		{"serve_failure", errors.Join(web.ErrServe, private), "serve_failed"},
		{"drain_timeout_precedence", errors.Join(web.ErrServe, web.ErrDrainTimeout, context.DeadlineExceeded, private), "http_drain_timeout"},
		{"startup_timeout", errors.Join(context.DeadlineExceeded, private), "startup_timeout"},
		{"canceled_config_with_cleanup", proc.StartupResult(errors.Join(context.Canceled, cfgErr, private), proc.ErrCleanup), "configuration_invalid component=provider field=CAFile reason=invalid cleanup=cleanup_failed"},
		{"assembly_failed_at_deadline", errors.Join(context.DeadlineExceeded, proc.ErrAssembly, private), "assembly_failed"},
		{"unknown_error_redacted", private, "unexpected_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := httpassembly.Failure(tc.err); got != tc.want {
				t.Fatalf("Failure(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}
