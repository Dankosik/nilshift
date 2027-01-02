package pgrun_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestFailureClassification(t *testing.T) {
	t.Parallel()
	cfg, err := pgconn.ParseConfig("postgres://127.0.0.1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return nil, os.ErrDeadlineExceeded
	}
	_, connTimeout := pgconn.ConnectConfig(t.Context(), cfg)

	expired, stopExpired := context.WithDeadline(t.Context(), time.Time{})
	t.Cleanup(stopExpired)

	errDrainTimeout := errors.New("test_drain_timeout")

	for _, tc := range []struct {
		name      string
		err       error
		wantPhase string
		wantCause string
	}{
		{"startup_error_primary", &proc.StartupError{Primary: service.ErrTrust, Cleanup: proc.ErrCleanup}, "startup", "trust_unavailable"},
		{"typed_nil_startup_error", (*proc.StartupError)(nil), "startup", "unexpected_error"},
		{"listen_error", service.ErrListen, "startup", "listen_failed"},
		{"listen_config_precedence", errors.Join(service.ErrListen, configerr.New("payments")), "startup", "configuration_invalid component=payments"},
		{"shutdown_drain_timeout", errDrainTimeout, "shutdown", "test_drain_timeout"},
		{"shutdown_drain_precedence", errors.Join(service.ErrServe, errDrainTimeout, proc.ErrCleanupTimeout), "shutdown", "test_drain_timeout"},
		{"shutdown_cleanup_timeout", proc.ErrCleanupTimeout, "shutdown", "cleanup_timeout"},
		{"shutdown_cleanup_precedence", errors.Join(service.ErrServe, proc.ErrCleanupTimeout), "shutdown", "cleanup_timeout"},
		{"serve_error", service.ErrServe, "serve", "serve_failed"},
		{"serve_deadline_precedence", errors.Join(service.ErrServe, context.DeadlineExceeded), "serve", "serve_failed"},
		{"serve_config_precedence", errors.Join(service.ErrServe, configerr.New("payments")), "serve", "serve_failed"},
		{"target_at_startup_deadline", proc.CheckStartup(expired, errors.Join(postgres.ErrTarget, errors.New("private"))), "startup", "postgres_target"},
		{"connection_timeout", connTimeout, "startup", "postgres_timeout"},
		{"connection_timeout_canceled", errors.Join(connTimeout, context.Canceled), "startup", "startup_canceled"},
		{"query_canceled", &pgconn.PgError{Code: pgerrcode.QueryCanceled}, "startup", "postgres_timeout"},
		{"too_many_connections", &pgconn.PgError{Code: pgerrcode.TooManyConnections}, "startup", "postgres_unavailable"},
		{"config_error", configerr.New("api").Field("Role", configerr.Unsupported), "startup", "configuration_invalid component=api field=Role reason=unsupported"},
		{"postgres_access_denied", &pgconn.PgError{Code: "42501"}, "startup", "postgres_access_denied"},
		{"postgres_auth_failed", &pgconn.PgError{Code: "28P01"}, "startup", "postgres_authentication_failed"},
		{"postgres_lock_unavailable", &pgconn.PgError{Code: "55P03"}, "startup", "postgres_lock_unavailable"},
		{"postgres_trust_failed", &tls.CertificateVerificationError{Err: errors.New("untrusted")}, "startup", "postgres_trust_failed"},
		{"postgres_unavailable", pgconn.ErrConnClosed, "startup", "postgres_unavailable"},
		{"unknown", errors.New("private-secret"), "startup", "unexpected_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			phase, cause := pgrun.Failure(tc.err, errDrainTimeout)
			if phase != tc.wantPhase || cause != tc.wantCause {
				t.Fatalf("Failure(%v) = (%q, %q), want (%q, %q)", tc.err, phase, cause, tc.wantPhase, tc.wantCause)
			}
		})
	}
}
