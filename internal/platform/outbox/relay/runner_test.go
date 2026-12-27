package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
)

func noopCheckAccess(context.Context, *pgxpool.Pool) error { return nil }

func noopAuthorize(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error { return nil }

func noopPublish(context.Context, string, *nats.Msg) (*js.PubAck, error) { return nil, nil }

func validRunner() Runner {
	return Runner{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: noopCheckAccess,
		Policy:      VerifyRecordedPublication(noopAuthorize),
		Register:    SingleQueue(1),
	}
}

func isolateRelayTelemetry(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	otel.SetMeterProvider(noop.NewMeterProvider())
}

func writeRelayYAML(t *testing.T, owner string, fix postgrestest.Fixture, extra string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay.yaml")
	content := fmt.Sprintf(`Postgres:
  Address: %s
  Database: %s
  User: %s_worker
  PasswordFile: %s
  CAFile: %s
  MaxConns: 1
JetStream:
  URL: tls://127.0.0.1:4222
  CAFile: %s
  CertFile: %s
  KeyFile: %s
  InboxPrefix: _INBOX.%s_pub
%s`, fix.Address, owner, owner, fix.PasswordFile, fix.CAFile, fix.CAFile, fix.CAFile, fix.PasswordFile, owner, extra)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunnerValidation(t *testing.T) {
	checkCalls, registerCalls := 0, 0
	countingCheck := func(context.Context, *pgxpool.Pool) error { checkCalls++; return nil }
	countingRegister := func(w *Worker) *jobs.Registry { registerCalls++; return SingleQueue(1)(w) }

	base := Runner{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: countingCheck,
		Policy:      VerifyRecordedPublication(noopAuthorize),
		Register:    countingRegister,
	}
	for name, mutate := range map[string]func(*Runner){
		"missing_owner":        func(r *Runner) { r.Owner = "" },
		"padded_owner":         func(r *Runner) { r.Owner = " orders " },
		"invalid_service_name": func(r *Runner) { r.ServiceName = "Bad Name" },
		"missing_register":     func(r *Runner) { r.Register = nil },
		"missing_policy":       func(r *Runner) { r.Policy = Policy{} },
		"missing_verifier":     func(r *Runner) { r.Policy = VerifyRecordedPublication(nil) },
		"single_queue_zero":    func(r *Runner) { r.Register = SingleQueue(0) },
	} {
		t.Run("process/"+name, func(t *testing.T) {
			r := base
			mutate(&r)
			if err := r.Run(t.Context(), Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Run(%s) = %v, want jobs.ErrRegistry", name, err)
			}
		})
	}
	if checkCalls != 0 || registerCalls != 0 {
		t.Fatalf("callbacks invoked on invalid specs: check=%d register=%d", checkCalls, registerCalls)
	}
}

func TestRunWithPublisherFailClosedAndErrorClassification(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)

	t.Run("nil_inputs_and_pre_done_context", func(t *testing.T) {
		checkCalls := 0
		r := Runner{
			CheckAccess: func(context.Context, *pgxpool.Pool) error { checkCalls++; return nil },
			Policy:      VerifyRecordedPublication(noopAuthorize),
			Register:    SingleQueue(1),
		}
		if err := (Runner{}).RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("zero runner = %v, want jobs.ErrRegistry", err)
		}
		missingPolicy := r
		missingPolicy.Policy = Policy{}
		if err := missingPolicy.RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("missing policy = %v, want jobs.ErrRegistry", err)
		}
		if err := r.RunWithPublisher(t.Context(), nil, noopPublish); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil pool = %v, want jobs.ErrRegistry", err)
		}
		if err := r.RunWithPublisher(t.Context(), pool, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil publish = %v, want jobs.ErrRegistry", err)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := r.RunWithPublisher(canceled, pool, noopPublish); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled = %v, want context.Canceled", err)
		}
		expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		if err := r.RunWithPublisher(expired, pool, noopPublish); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pre-expired = %v, want context.DeadlineExceeded", err)
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times on rejected inputs", checkCalls)
		}
	})

	t.Run("check_access_deadline_and_error_classification", func(t *testing.T) {
		denied := &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege, Message: "RELAY_SQL_CANARY"}
		var sawDeadline bool
		var remaining time.Duration
		failRegister := func(*Worker) *jobs.Registry {
			t.Fatal("Register entered after CheckAccess failure")
			return nil
		}
		r := Runner{
			CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error {
				d, ok := ctx.Deadline()
				sawDeadline, remaining = ok, time.Until(d)
				return denied
			},
			Policy:   VerifyRecordedPublication(noopAuthorize),
			Register: failRegister,
		}
		if err := r.RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrAccess) || !errors.Is(err, denied) ||
			err.Error() != jobs.ErrAccess.Error() {
			t.Fatalf("42501 error = %v, want jobs.ErrAccess and original SQL error", err)
		}
		if !sawDeadline || remaining <= 0 || remaining > worker.StartupTimeout {
			t.Fatalf("unexpected startup deadline: ok=%v remaining=%v", sawDeadline, remaining)
		}

		for _, tc := range []struct {
			name          string
			accessErr     error
			wantErr       error
			forbidErr     error
			wantReason    string
			preserveCause error
		}{
			{"explicit_jobs_err_access", jobs.ErrAccess, jobs.ErrAccess, nil, "job_access_check_failed", nil},
			{"outbox_err_invalid", outbox.ErrInvalid, jobs.ErrRegistry, nil, "job_registry_invalid", nil},
			{"postgres_target_as_startup", postgres.ErrTarget, jobs.ErrStartup, jobs.ErrAccess, "job_startup_failed", postgres.ErrTarget},
			{"missing_table_not_access", &pgconn.PgError{Code: pgerrcode.UndefinedTable}, jobs.ErrStartup, jobs.ErrAccess, "job_startup_failed", nil},
			{"internal_deadline_as_startup", context.DeadlineExceeded, jobs.ErrStartup, context.DeadlineExceeded, "job_startup_failed", nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := Runner{
					CheckAccess: func(context.Context, *pgxpool.Pool) error { return tc.accessErr },
					Policy:      VerifyRecordedPublication(noopAuthorize),
					Register:    failRegister,
				}
				err := r.RunWithPublisher(t.Context(), pool, noopPublish)
				if !errors.Is(err, tc.wantErr) || (tc.forbidErr != nil && errors.Is(err, tc.forbidErr)) ||
					(tc.preserveCause != nil && !errors.Is(err, tc.preserveCause)) || reason(err) != tc.wantReason {
					t.Fatalf("%s got err=%v reason=%q, want err=%v reason=%q", tc.name, err, reason(err), tc.wantErr, tc.wantReason)
				}
			})
		}
	})

	t.Run("preserve_classified_startup_failure", func(t *testing.T) {
		r := validRunner()
		r.CheckAccess = func(context.Context, *pgxpool.Pool) error { return jobs.ErrStartup }
		if err := r.RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrStartup) || err.Error() != "job_startup_failed" {
			t.Fatalf("classified startup error wrapped again: %v", err)
		}
	})

	t.Run("parent_cancel_during_check_access", func(t *testing.T) {
		for _, returnErr := range []error{nil, jobs.ErrAccess, &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}} {
			parent, cancel := context.WithCancel(t.Context())
			r := Runner{
				CheckAccess: func(context.Context, *pgxpool.Pool) error { cancel(); return returnErr },
				Policy:      VerifyRecordedPublication(noopAuthorize),
				Register: func(*Worker) *jobs.Registry {
					t.Fatal("Register entered after parent cancellation")
					return nil
				},
			}
			if err := r.RunWithPublisher(parent, pool, noopPublish); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel with returnErr=%v got %v, want context.Canceled", returnErr, err)
			}
		}
	})

	t.Run("river_access_query_failure_wrapped_as_err_startup_over_drain", func(t *testing.T) {
		r := Runner{CheckAccess: noopCheckAccess, Policy: VerifyRecordedPublication(noopAuthorize), Register: SingleQueue(1)}
		err := r.RunWithPublisher(t.Context(), pool, noopPublish)
		if !errors.Is(err, jobs.ErrStartup) {
			t.Fatalf("RunWithPublisher against unreachable PG = %v, want jobs.ErrStartup", err)
		}
		if got := reason(errors.Join(err, jetstream.ErrDrain)); got != "job_startup_failed" {
			t.Fatalf("reason(joined river startup + drain) = %q, want job_startup_failed", got)
		}
	})
}

func TestRunStartupOrderAndShutdownCleanup(t *testing.T) {
	t.Run("pre_done_does_not_initialize_telemetry", func(t *testing.T) {
		isolateRelayTelemetry(t)
		before := otel.GetTracerProvider()
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		badTel := Config{Telemetry: &telemetry.Config{Enabled: true, Endpoint: "bad"}}
		if err := validRunner().Run(canceled, badTel); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Run = %v, want context.Canceled", err)
		}
		expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		if err := validRunner().Run(expired, Config{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pre-expired Run = %v, want context.DeadlineExceeded", err)
		}
		if otel.GetTracerProvider() != before {
			t.Fatal("pre-done Run mutated global TracerProvider")
		}
	})

	t.Run("invalid_enabled_telemetry_rejected_before_postgres_or_access", func(t *testing.T) {
		isolateRelayTelemetry(t)
		fix := postgrestest.WriteFixture(t, "relay-secret-pass-canary\n")
		r := validRunner()
		r.CheckAccess = func(context.Context, *pgxpool.Pool) error {
			t.Fatal("CheckAccess entered despite invalid telemetry")
			return nil
		}
		cfg := Config{
			Postgres:  fix.Config("orders", "orders_worker"),
			Telemetry: &telemetry.Config{Enabled: true, Endpoint: "https://bad.test:4318", SampleRatio: 1},
		}
		if err := r.Run(t.Context(), cfg); !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid telemetry Run = %v, want telemetry.ErrConfig", err)
		}
	})

	t.Run("access_failure_skips_jetstream_and_closes_pool", func(t *testing.T) {
		isolateRelayTelemetry(t)
		fix := postgrestest.WriteFixture(t, "relay-secret-pass-canary\n")
		jsLn, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var brokerDials atomic.Int32
		var acceptWG sync.WaitGroup
		acceptWG.Go(func() {
			for {
				conn, acceptErr := jsLn.Accept()
				if acceptErr != nil {
					return
				}
				brokerDials.Add(1)
				_ = conn.Close()
			}
		})
		t.Cleanup(func() {
			_ = jsLn.Close()
			acceptWG.Wait()
		})

		var poolRef atomic.Pointer[pgxpool.Pool]
		r := validRunner()
		r.CheckAccess = func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef.Store(pool)
			return jobs.ErrAccess
		}
		cfg := Config{
			Postgres: fix.Config("orders", "orders_worker"),
			JetStream: jetstream.Config{
				URL:         "tls://" + jsLn.Addr().String(),
				CAFile:      fix.CAFile,
				CertFile:    fix.CAFile,
				KeyFile:     fix.PasswordFile,
				InboxPrefix: "_INBOX.orders_pub",
			},
		}
		if err := r.Run(t.Context(), cfg); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("access failure Run = %v, want jobs.ErrAccess", err)
		}
		if brokerDials.Load() != 0 {
			t.Fatalf("JetStream dialed %d times despite CheckAccess failure", brokerDials.Load())
		}
		if pool := poolRef.Load(); pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
			t.Fatal("pool was not closed after CheckAccess failure")
		}
	})
}

func TestExecuteFlagsRedactionAndReasonPrecedence(t *testing.T) {
	fix := postgrestest.WriteFixture(t, "relay-secret-pass-canary\n")
	const canaryMarker = "RELAY_CONFIG_CANARY"
	validPath := writeRelayYAML(t, "orders", fix, "")
	invalidYAML := writeRelayYAML(t, "orders", fix, canaryMarker+": leak\n")

	t.Run("invalid_spec_reports_registry_invalid", func(t *testing.T) {
		var stderr bytes.Buffer
		code := (Runner{}).execute(t.Context(), []string{"-f", validPath}, &stderr, validPath)
		if code != 1 || stderr.String() != "relay failed job_registry_invalid\n" {
			t.Fatalf("invalid spec got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("flag_f_overrides_default_config", func(t *testing.T) {
		isolateRelayTelemetry(t)
		r := validRunner()
		r.CheckAccess = func(context.Context, *pgxpool.Pool) error { return jobs.ErrAccess }
		var stderr bytes.Buffer
		code := r.execute(t.Context(), []string{"-f", validPath}, &stderr, invalidYAML)
		if code != 1 || stderr.String() != "orders worker failed job_access_check_failed\n" {
			t.Fatalf("flag -f override got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("flag_and_yaml_errors_redacted", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			args       []string
			defaultCfg string
			want       string
		}{
			{"unknown_flag", []string{"--" + canaryMarker + "=1"}, validPath, "reason=invalid_flags"},
			{"duplicate_f", []string{"-f", validPath, "-f", canaryMarker}, validPath, "field=-f reason=conflict"},
			{"blank_f", []string{"-f", "   "}, validPath, "field=-f reason=required"},
			{"extra_positional", []string{"-f", validPath, canaryMarker}, validPath, "reason=invalid_flags"},
			{"blank_default_config", nil, "   ", "field=-f reason=required"},
			{"missing_config_file", []string{"-f", filepath.Join(t.TempDir(), canaryMarker+".yaml")}, validPath, "reason=unreadable"},
			{"invalid_yaml_field", []string{"-f", invalidYAML}, validPath, "reason=schema"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := validRunner().execute(t.Context(), tc.args, &stderr, tc.defaultCfg)
				want := "orders worker failed configuration_invalid component=config " + tc.want + "\n"
				if code != 1 || stderr.String() != want {
					t.Fatalf("%s got code=%d stderr=%q, want %q", tc.name, code, stderr.String(), want)
				}
				for _, forbidden := range []string{canaryMarker, "flag provided", "Usage of"} {
					if strings.Contains(stderr.String(), forbidden) {
						t.Fatalf("%s leaked %q in stderr %q", tc.name, forbidden, stderr.String())
					}
				}
			})
		}
	})

	t.Run("pre_canceled_before_load_reports_startup_canceled", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		var stderr bytes.Buffer
		code := validRunner().execute(canceled, []string{"-f", "missing.yaml"}, &stderr, validPath)
		if code != 1 || stderr.String() != "orders worker failed startup_canceled\n" {
			t.Fatalf("pre-canceled execute got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("reason_classification_and_precedence", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			runErr     error
			wantCode   int
			wantStderr string
		}{
			{"clean_exit", nil, 0, ""},
			{"startup_and_drain", &proc.StartupError{Primary: worker.ErrStartup, Cleanup: errors.Join(proc.ErrCleanup, jetstream.ErrDrain)}, 1, "orders worker failed job_startup_failed cleanup=jetstream_drain\n"},
			{"broker_close", errors.Join(proc.ErrCleanup, jetstream.ErrDrain), 1, "orders worker failed jetstream_drain\n"},
			{"broker_and_pool_timeout", errors.Join(proc.ErrCleanup, jetstream.ErrDrain, proc.ErrCleanupTimeout), 1, "orders worker failed cleanup_timeout\n"},
			{"release_timeout", errors.Join(proc.ErrCleanupTimeout, worker.ErrStartup), 1, "orders worker failed cleanup_timeout\n"},
			{"drain_timeout", jobs.ErrDrainTimeout, 1, "orders worker failed job_drain_timeout\n"},
			{"registry_over_drain", errors.Join(jobs.ErrRegistry, jetstream.ErrDrain), 1, "orders worker failed job_registry_invalid\n"},
			{"jobs_config", jobs.ErrConfig, 1, "orders worker failed configuration_invalid component=worker\n"},
			{"worker_config", worker.ErrConfig, 1, "orders worker failed configuration_invalid component=worker\n"},
			{"jetstream_config", jetstream.ErrConfig, 1, "orders worker failed configuration_invalid component=jetstream\n"},
			{"access_over_drain", errors.Join(jobs.ErrAccess, jetstream.ErrDrain), 1, "orders worker failed job_access_check_failed\n"},
			{"unknown_kind_over_drain", errors.Join(jobs.ErrUnknownKind, jetstream.ErrDrain), 1, "orders worker failed job_kind_unregistered, restore a worker with compatible job decoders and queue bindings before retrying\n"},
			{"unavailable_over_drain", errors.Join(jetstream.ErrUnavailable, jetstream.ErrDrain), 1, "orders worker failed jetstream_unavailable\n"},
			{"canceled_over_drain", errors.Join(context.Canceled, jetstream.ErrDrain), 1, "orders worker failed startup_canceled\n"},
			{"startup_timeout", context.DeadlineExceeded, 1, "orders worker failed startup_timeout\n"},
			{"startup_over_drain", errors.Join(jobs.ErrStartup, jetstream.ErrDrain), 1, "orders worker failed job_startup_failed\n"},
			{"jetstream_drain", jetstream.ErrDrain, 1, "orders worker failed jetstream_drain\n"},
			{"raw_secret_error_redacted", errors.New("raw sql " + canaryMarker), 1, "orders worker failed job_startup_failed\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := validRunner().report(&stderr, tc.runErr)
				if code != tc.wantCode || stderr.String() != tc.wantStderr {
					t.Fatalf("%s got code=%d stderr=%q, want code=%d stderr=%q", tc.name, code, stderr.String(), tc.wantCode, tc.wantStderr)
				}
				if strings.Contains(stderr.String(), canaryMarker) {
					t.Fatalf("%s leaked secret in stderr: %q", tc.name, stderr.String())
				}
			})
		}
	})
}
