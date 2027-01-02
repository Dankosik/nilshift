package worker_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
)

func TestKnownStartupReasonAndStartupReasons(t *testing.T) {
	t.Run("generic_known_startup_reason", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			err       error
			wantText  string
			wantPhase error
			wantOK    bool
		}{
			{"drain_timeout", worker.ErrDrainTimeout, worker.ErrDrainTimeout.Error(), worker.ErrDrainTimeout, true},
			{"proc_drain", proc.ErrDrain, proc.ErrDrain.Error(), proc.ErrDrain, true},
			{"cleanup_timeout", proc.ErrCleanupTimeout, proc.ErrCleanupTimeout.Error(), proc.ErrCleanupTimeout, true},
			{"cleanup", proc.ErrCleanup, proc.ErrCleanup.Error(), proc.ErrCleanup, true},
			{"assembly", proc.ErrAssembly, proc.ErrAssembly.Error(), proc.ErrAssembly, true},
			{"registration", proc.ErrRegistration, proc.ErrRegistration.Error(), proc.ErrRegistration, true},
			{"config", worker.ErrConfig, "configuration_invalid component=worker", nil, true},
			{"listen", service.ErrListen, "listen_failed", nil, true},
			{"serve", service.ErrServe, "serve_failed", nil, true},
			{"trust", service.ErrTrust, "trust_unavailable", nil, true},
			{"canceled", context.Canceled, "startup_canceled", nil, true},
			{"deadline", context.DeadlineExceeded, "startup_timeout", nil, true},
			{"startup_timeout", worker.ErrStartupTimeout, "startup_timeout", nil, true},
			{"startup", worker.ErrStartup, worker.ErrStartup.Error(), nil, true},
			{"startup_error_primary", &proc.StartupError{Primary: worker.ErrStartupTimeout, Cleanup: proc.ErrCleanup}, "startup_timeout", nil, true},
			{"typed_nil_startup_error", (*proc.StartupError)(nil), "", nil, false},
			{"unknown", errors.New("private-canary"), "", nil, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, ok := worker.KnownStartupReason(tc.err)
				if ok != tc.wantOK || got.Text != tc.wantText || !errors.Is(got.LifecycleError, tc.wantPhase) {
					t.Errorf("KnownStartupReason(%v) = (%+v, %t), want (%q, %v, %t)", tc.err, got, ok, tc.wantText, tc.wantPhase, tc.wantOK)
				}
			})
		}
	})

	t.Run("layered_domain_and_runtime_precedence", func(t *testing.T) {
		errDomain := errors.New("domain_problem")
		errAccess := errors.New("domain_access_denied")
		errStartup := errors.New("domain_startup_failed")
		errRuntime := errors.New("domain_runtime_failed")
		reasons := worker.StartupReasons{
			DrainTimeout: "custom_drain_timeout",
			AccessError:  errAccess,
			StartupError: errStartup,
			Fallback:     "custom_fallback",
			Domain: func(err error) (string, bool) {
				if errors.Is(err, errDomain) {
					return errDomain.Error(), true
				}
				return "", false
			},
			Runtime: func(err error) (string, bool) {
				if errors.Is(err, errRuntime) {
					return errRuntime.Error(), true
				}
				return "", false
			},
		}

		for _, tc := range []struct {
			name string
			err  error
			want string
		}{
			{"custom_drain_timeout", errors.Join(errDomain, worker.ErrDrainTimeout), "custom_drain_timeout"},
			{"startup_error_primary_domain", &proc.StartupError{Primary: errDomain, Cleanup: proc.ErrCleanupTimeout}, "domain_problem"},
			{"config_precedes_listen", errors.Join(service.ErrListen, configerr.New("x").Field("F", configerr.Invalid)), "configuration_invalid component=x field=F reason=invalid"},
			{"listen_precedes_domain", errors.Join(errDomain, service.ErrListen), "listen_failed"},
			{"domain_precedes_canceled", errors.Join(context.Canceled, errDomain), "domain_problem"},
			{"access_precedes_timeout", errors.Join(worker.ErrStartupTimeout, errAccess), "domain_access_denied"},
			{"pg_privilege_maps_to_access", &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}, "domain_access_denied"},
			{"startup_timeout_precedes_startup", worker.ErrStartupTimeout, "startup_timeout"},
			{"domain_startup_uses_fallback", errors.Join(errRuntime, errStartup), "custom_fallback"},
			{"worker_startup_uses_fallback", errors.Join(errRuntime, worker.ErrStartup), "custom_fallback"},
			{"runtime_when_no_startup_matched", errRuntime, "domain_runtime_failed"},
			{"unknown_uses_fallback", errors.New("private"), "custom_fallback"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if got := reasons.Reason(tc.err); got != tc.want {
					t.Errorf("Reason(%v) = %q, want %q", tc.err, got, tc.want)
				}
			})
		}
	})
}
