package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
)

func noopCheckAccess(context.Context, *pgxpool.Pool) error { return nil }

func noopApply(context.Context, *pgxpool.Pool, Config, *proc.Scope) (inbox.Handler, error) {
	return inbox.Handle("orders.created", func(m event.Message) (event.Identity, struct{}, error) {
		id, err := event.Parse(m)
		return id, struct{}{}, err
	}, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, struct{}) error { return nil }), nil
}

func validSpec() Subscriber[Config] {
	return Subscriber[Config]{
		Owner:       "orders",
		ServiceName: "orders-subscriber",
		Stream:      "ORDERS",
		Subject:     "orders.created.v1",
		CheckAccess: noopCheckAccess,
		Apply:       noopApply,
	}
}

func validYAMLFile(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "subscriber.yaml")
	content := `Postgres:
  Address: postgres.test:5432
  Database: orders
  User: orders_worker
  PasswordFile: /config/password
  CAFile: /config/ca.crt
  MaxConns: 2
JetStream:
  URL: tls://broker.test:4222
  CAFile: /config/broker_ca.crt
  CertFile: /config/sub.crt
  KeyFile: /config/sub.key
  InboxPrefix: _INBOX.orders_sub
LogicalConsumer: orders.created
Durable: ORDERS_CREATED
Generation: g1
`
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestSubscriberValidation(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "worker-pass-canary\n")
	applyCalls := 0
	countingApply := func(ctx context.Context, pool *pgxpool.Pool, cfg Config, life *proc.Scope) (inbox.Handler, error) {
		applyCalls++
		return noopApply(ctx, pool, cfg, life)
	}
	validCfg := Config{
		Postgres:        fix.Config("orders", "orders_worker"),
		LogicalConsumer: "orders.created",
		Durable:         "ORDERS_CREATED",
		Generation:      "g1",
	}

	for name, mutate := range map[string]func(*Subscriber[Config]){
		"missing_owner":        func(s *Subscriber[Config]) { s.Owner = "" },
		"padded_owner":         func(s *Subscriber[Config]) { s.Owner = " orders " },
		"invalid_service_name": func(s *Subscriber[Config]) { s.ServiceName = "Bad Name" },
		"missing_stream":       func(s *Subscriber[Config]) { s.Stream = "" },
		"padded_stream":        func(s *Subscriber[Config]) { s.Stream = " ORDERS " },
		"missing_subject":      func(s *Subscriber[Config]) { s.Subject = "" },
		"padded_subject":       func(s *Subscriber[Config]) { s.Subject = " orders.created.v1 " },
		"missing_check_access": func(s *Subscriber[Config]) { s.CheckAccess = nil },
		"missing_apply":        func(s *Subscriber[Config]) { s.Apply = nil },
	} {
		t.Run("spec/"+name, func(t *testing.T) {
			spec := validSpec()
			spec.Apply = countingApply
			mutate(&spec)
			if err := spec.Run(t.Context(), validCfg); !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) {
				t.Fatalf("Run(%s) = %v, want ErrAssembly", name, err)
			}
		})
	}

	spec := validSpec()
	spec.Apply = countingApply
	for name, mutate := range map[string]func(*Config){
		"empty_logical_consumer": func(c *Config) { c.LogicalConsumer = "" },
		"padded_durable":         func(c *Config) { c.Durable = " ORDERS_CREATED " },
		"empty_generation":       func(c *Config) { c.Generation = "" },
		"invalid_telemetry":      func(c *Config) { c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"} },
	} {
		t.Run("config/"+name, func(t *testing.T) {
			cfg := validCfg
			mutate(&cfg)
			err := spec.Run(t.Context(), cfg)
			if name == "invalid_telemetry" {
				if !errors.Is(err, telemetry.ErrConfig) {
					t.Fatalf("Run(%s) = %v, want telemetry.ErrConfig", name, err)
				}
				return
			}
			if !errors.Is(err, ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", name, err)
			}
		})
	}
	if applyCalls != 0 {
		t.Fatalf("Apply called %d times on invalid specs/configs", applyCalls)
	}

	noPG := validCfg
	noPG.Postgres = postgres.Config{}
	if err := spec.Run(t.Context(), noPG); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("missing postgres config = %v, want postgres.ErrConfig", err)
	}
	if applyCalls != 0 {
		t.Fatalf("Apply called %d times before opening pool", applyCalls)
	}

	wrong := validCfg
	wrong.LogicalConsumer = "reassigned"
	err := spec.Run(t.Context(), wrong)
	if detail, ok := configerr.Details(err); !errors.Is(err, ErrConfig) || !ok || detail.Component != "inbox" || detail.Field != "LogicalConsumer" || detail.Reason != "conflict" {
		t.Fatalf("reassigned handler = %v", err)
	}

	fixedHandler, err := noopApply(t.Context(), nil, validCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	fixedSpec := validSpec()
	fixedSpec.Apply = Fixed[Config](fixedHandler)
	if err := fixedSpec.Run(t.Context(), wrong); !errors.Is(err, ErrConfig) {
		t.Fatalf("fixed handler with mismatched consumer = %v", err)
	}

	nilApplySpec := validSpec()
	nilApplySpec.Apply = func(context.Context, *pgxpool.Pool, Config, *proc.Scope) (inbox.Handler, error) {
		return inbox.Handler{}, nil
	}
	if err := nilApplySpec.Run(t.Context(), validCfg); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil apply return = %v, want ErrAssembly", err)
	}

	var gotConsumer string
	errApplySpec := validSpec()
	errApplySpec.Apply = func(_ context.Context, _ *pgxpool.Pool, cfg Config, _ *proc.Scope) (inbox.Handler, error) {
		gotConsumer = cfg.LogicalConsumer
		return inbox.Handler{}, ErrAccess
	}
	if err := errApplySpec.Run(t.Context(), validCfg); !errors.Is(err, ErrAccess) || gotConsumer != validCfg.LogicalConsumer {
		t.Fatalf("apply error got err=%v consumer=%q", err, gotConsumer)
	}
}

type customSubscriberConfig struct {
	Config `yaml:",inline"`
	Batch  int `yaml:"Batch"`
}

func (c customSubscriberConfig) Validate() error {
	if c.Batch < 1 {
		return configerr.New("orders").Field("Batch", configerr.OutOfRange)
	}
	return nil
}

func TestSubscriberCustomConfigPoolAndScopeCleanup(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "worker-pass-canary\n")
	base := Config{
		Postgres:        fix.Config("orders", "orders_worker"),
		LogicalConsumer: "orders.created",
		Durable:         "ORDERS_CREATED",
		Generation:      "g1",
	}
	cfg := customSubscriberConfig{Config: base, Batch: 5}

	makeSpec := func(apply func(context.Context, *pgxpool.Pool, customSubscriberConfig, *proc.Scope) (inbox.Handler, error)) Subscriber[customSubscriberConfig] {
		return Subscriber[customSubscriberConfig]{
			Owner:       "orders",
			ServiceName: "orders-subscriber",
			Stream:      "ORDERS",
			Subject:     "orders.created.v1",
			CheckAccess: noopCheckAccess,
			Apply:       apply,
		}
	}

	badBatch := cfg
	badBatch.Batch = 0
	if d, ok := configerr.Details(makeSpec(func(context.Context, *pgxpool.Pool, customSubscriberConfig, *proc.Scope) (inbox.Handler, error) {
		t.Fatal("invalid custom config reached Apply")
		return inbox.Handler{}, nil
	}).Run(t.Context(), badBatch)); !ok || d.Component != "orders" || d.Field != "Batch" {
		t.Fatalf("invalid product field = %+v", d)
	}

	badBase := cfg
	badBase.Durable = ""
	if d, ok := configerr.Details(makeSpec(func(context.Context, *pgxpool.Pool, customSubscriberConfig, *proc.Scope) (inbox.Handler, error) {
		t.Fatal("invalid embedded base config reached Apply")
		return inbox.Handler{}, nil
	}).Run(t.Context(), badBase)); !ok || d.Component != "inbox" || d.Field != "Durable" {
		t.Fatalf("shadowed base config validation skipped: %+v", d)
	}

	reqFailed := errors.New("outbound dependency down")
	for _, tc := range []struct {
		name    string
		outcome string
		wantErr error
	}{
		{"apply_error", "apply_err", ErrAccess},
		{"invalid_handler", "invalid", configerr.ErrAssembly},
		{"mismatched_consumer", "mismatch", ErrConfig},
		{"scope_require_failed", "require", reqFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotBatch int
			var gotPool *pgxpool.Pool
			var gotDeadline bool
			var closed int
			spec := makeSpec(func(startup context.Context, pool *pgxpool.Pool, c customSubscriberConfig, life *proc.Scope) (inbox.Handler, error) {
				_, gotDeadline = startup.Deadline()
				gotBatch = c.Batch
				gotPool = pool
				if err := life.OnClose(func(context.Context) error {
					closed++
					if postgrestest.IsClosedPool(t.Context(), pool) {
						t.Error("pool closed before scope resource cleanup")
					}
					return nil
				}); err != nil {
					return inbox.Handler{}, err
				}
				switch tc.outcome {
				case "apply_err":
					return inbox.Handler{}, ErrAccess
				case "invalid":
					return inbox.Handler{}, nil
				case "mismatch":
					return inbox.Handle("other.consumer", func(m event.Message) (event.Identity, struct{}, error) {
						id, err := event.Parse(m)
						return id, struct{}{}, err
					}, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, struct{}) error { return nil }), nil
				default:
					if err := life.Require(func(context.Context) error { return reqFailed }); err != nil {
						return inbox.Handler{}, err
					}
					return inbox.Handle(c.LogicalConsumer, func(m event.Message) (event.Identity, struct{}, error) {
						id, err := event.Parse(m)
						return id, struct{}{}, err
					}, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, struct{}) error { return nil }), nil
				}
			})
			err := spec.Run(t.Context(), cfg)
			if !errors.Is(err, tc.wantErr) || !gotDeadline || gotBatch != 5 || gotPool == nil || closed != 1 || !postgrestest.IsClosedPool(t.Context(), gotPool) {
				t.Fatalf("%s: err=%v deadline=%t batch=%d pool=%v closed=%d", tc.name, err, gotDeadline, gotBatch, gotPool != nil, closed)
			}
		})
	}

	t.Run("yaml_loads_custom_config", func(t *testing.T) {
		yamlData, err := os.ReadFile(validYAMLFile(t))
		if err != nil {
			t.Fatal(err)
		}
		customFile := filepath.Join(t.TempDir(), "custom.yaml")
		if err := os.WriteFile(customFile, append(yamlData, []byte("Batch: 9\n")...), 0o600); err != nil {
			t.Fatal(err)
		}
		var loaded customSubscriberConfig
		var stderr bytes.Buffer
		spec := makeSpec(func(context.Context, *pgxpool.Pool, customSubscriberConfig, *proc.Scope) (inbox.Handler, error) {
			return inbox.Handler{}, nil
		})
		code := spec.execute(t.Context(), execEnv[customSubscriberConfig]{
			defaultConfig: customFile,
			stderr:        &stderr,
			run: func(_ context.Context, c customSubscriberConfig) error {
				loaded = c
				return nil
			},
		})
		if code != 0 || stderr.Len() != 0 || loaded.Batch != 9 || loaded.LogicalConsumer != "orders.created" {
			t.Fatalf("custom YAML execute: code=%d stderr=%q loaded=%+v", code, stderr.String(), loaded)
		}
	})
}

type delayedCancellation struct {
	context.Context
	release          <-chan struct{}
	cancelOnRegister context.CancelFunc
}

func (delayedCancellation) Value(any) any { return nil }

func (c delayedCancellation) AfterFunc(f func()) func() bool {
	if c.cancelOnRegister != nil {
		c.cancelOnRegister()
	}
	return context.AfterFunc(c.Context, func() {
		<-c.release
		f()
	})
}

func TestStopBeforeCancellationReachesSubscriber(t *testing.T) {
	cfg := validYAMLFile(t)
	for _, phase := range []string{"startup", "drain"} {
		t.Run(phase, func(t *testing.T) {
			logs := oteltest.CaptureLogs(t)
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				release := make(chan struct{})
				ctx := delayedCancellation{Context: parent, release: release}
				if phase == "startup" {
					ctx.cancelOnRegister = cancel
				}
				go func() {
					<-parent.Done()
					synctest.Wait()
					close(release)
				}()
				var stderr bytes.Buffer
				code := validSpec().execute(ctx, execEnv[Config]{
					defaultConfig: cfg,
					stderr:        &stderr,
					run: func(context.Context, Config) error {
						cancel()
						return nil
					},
				})
				log := logs.String()
				if strings.Count(log, "orders_subscriber_stopping") != 1 {
					t.Fatalf("exit %d, expected one stop notice: %s", code, log)
				}
				drained := strings.Index(log, "orders_subscriber_drained")
				if phase == "startup" {
					if code != 1 || drained >= 0 || stderr.String() != "orders subscriber failed startup_canceled\n" {
						t.Fatalf("startup cancellation: exit %d, %s %s", code, &stderr, log)
					}
				} else if code != 0 || drained < strings.Index(log, "orders_subscriber_stopping") {
					t.Fatalf("exit %d, expected stop before drain: %s", code, log)
				}
			})
		})
	}
}

func TestExecuteReleasesStopAndClassifiesReasons(t *testing.T) {
	spec := validSpec()
	cfgPath := validYAMLFile(t)

	runExec := func(
		t *testing.T,
		s Subscriber[Config],
		env execEnv[Config],
		runFn func(context.Context, context.CancelFunc, Config) error,
	) (code int, wrapped bool, stderr string) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var buf bytes.Buffer
		logs := oteltest.CaptureLogs(t)
		env.run = func(runCtx context.Context, cfg Config) error { return runFn(runCtx, cancel, cfg) }
		env.stderr = &buf
		code = s.execute(ctx, env)
		return code, strings.Contains(logs.String(), "_stopping"), buf.String()
	}

	const secretMarker = "SECRET_SUBSCRIBER_FLAG_CANARY"
	for _, tc := range []struct {
		name     string
		spec     Subscriber[Config]
		file     string
		args     []string
		wantLine string
	}{
		{"invalid_spec", Subscriber[Config]{}, cfgPath, nil, "subscriber failed assembly_invalid\n"},
		{"missing_config", spec, filepath.Join(t.TempDir(), "missing.yaml"), nil, "orders subscriber failed configuration_invalid component=config reason=unreadable\n"},
		{"invalid_flag_redacted", spec, cfgPath, []string{"--" + secretMarker + "=leak"}, "orders subscriber failed configuration_invalid component=config reason=invalid_flags\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, wrapped, stderr := runExec(t, tc.spec, execEnv[Config]{defaultConfig: tc.file, args: tc.args}, func(context.Context, context.CancelFunc, Config) error {
				t.Fatal("runFn must not run")
				return nil
			})
			if code != 1 || wrapped || stderr != tc.wantLine || strings.Contains(stderr, secretMarker) {
				t.Fatalf("%s got code=%d wrapped=%v stderr=%q want=%q", tc.name, code, wrapped, stderr, tc.wantLine)
			}
		})
	}

	t.Run("flag_f_overrides_invalid_default_config", func(t *testing.T) {
		var loaded Config
		env := execEnv[Config]{defaultConfig: filepath.Join(t.TempDir(), "missing.yaml"), args: []string{"-f", cfgPath}}
		code, wrapped, stderr := runExec(t, spec, env, func(_ context.Context, _ context.CancelFunc, cfg Config) error {
			loaded = cfg
			return nil
		})
		if code != 0 || wrapped || stderr != "" || loaded.LogicalConsumer != "orders.created" {
			t.Fatalf("flag -f override got code=%d wrapped=%v stderr=%q loaded=%+v", code, wrapped, stderr, loaded)
		}
	})

	for _, tc := range []struct {
		name       string
		runErr     error
		wantReason string
	}{
		{"config_over_pull", errors.Join(inbox.ErrPull, ErrConfig), "configuration_invalid component=inbox"},
		{"jetstream_consumer_field", errors.Join(jetstream.ErrConsumer, jetstream.ErrConfig.Field("FilterSubject", configerr.Conflict)), "configuration_invalid component=jetstream field=FilterSubject reason=conflict"},
		{"access_error", ErrAccess, ErrAccess.Error()},
		{"insufficient_privilege", &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}, ErrAccess.Error()},
		{"jetstream_consumer", errors.Join(jetstream.ErrConsumer, jetstream.ErrDrain), jetstream.ErrConsumer.Error()},
		{"jetstream_unavailable", errors.Join(jetstream.ErrUnavailable, jetstream.ErrDrain), jetstream.ErrUnavailable.Error()},
		{"jetstream_denied", errors.Join(jetstream.ErrPermission, jetstream.ErrDrain), "jetstream_access_denied"},
		{"startup_canceled", errors.Join(context.Canceled, jetstream.ErrDrain), "startup_canceled"},
		{"startup_timeout", context.DeadlineExceeded, "startup_timeout"},
		{"worker_startup", errors.Join(worker.ErrStartup, jetstream.ErrDrain), "orders_subscriber_failed"},
		{"startup_over_fetch", errors.Join(inbox.ErrFetch, errStartup, jetstream.ErrDrain), "orders_subscriber_failed"},
		{"probe_drain_timeout", errors.Join(inbox.ErrFetch, worker.ErrDrainTimeout), "subscriber_drain_timeout"},
		{"drain_over_metadata", errors.Join(inbox.ErrMetadataMismatch, jetstream.ErrDrain), jetstream.ErrDrain.Error()},
		{"pool_cleanup_timeout", proc.ErrCleanupTimeout, "cleanup_timeout"},
		{"pull_failed", fmt.Errorf("broker tls://user:canary@broker.test: %w", inbox.ErrPull), "inbox_pull_failed"},
		{"fetch_failed", errors.Join(errors.New("broker tls://user:canary@broker.test"), inbox.ErrFetch), "inbox_fetch_failed"},
		{"metadata_mismatch", inbox.ErrMetadataMismatch, "inbox_metadata_mismatch"},
		{"unexpected_error_redacted", errors.New("raw sql secret"), "orders_subscriber_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, wrapped, stderr := runExec(t, spec, execEnv[Config]{defaultConfig: cfgPath}, func(context.Context, context.CancelFunc, Config) error {
				return tc.runErr
			})
			wantLine := "orders subscriber failed " + tc.wantReason + "\n"
			if code != 1 || wrapped || stderr != wantLine {
				t.Fatalf("%s got code=%d wrapped=%v stderr=%q want=%q", tc.name, code, wrapped, stderr, wantLine)
			}
		})
	}

	t.Run("startup_cancellation_distinct_from_clean_drain", func(t *testing.T) {
		code, wrapped, stderr := runExec(t, spec, execEnv[Config]{defaultConfig: cfgPath}, func(_ context.Context, cancel context.CancelFunc, _ Config) error {
			cancel()
			return context.Canceled
		})
		want := "orders subscriber failed startup_canceled\n"
		if code != 1 || !wrapped || stderr != want {
			t.Fatalf("startup cancel got code=%d wrapped=%v stderr=%q want=%q", code, wrapped, stderr, want)
		}
	})

	t.Run("clean_stop_during_processing_exits_zero_after_wrapup", func(t *testing.T) {
		var loaded Config
		code, wrapped, stderr := runExec(t, spec, execEnv[Config]{defaultConfig: cfgPath}, func(_ context.Context, cancel context.CancelFunc, cfg Config) error {
			loaded = cfg
			cancel()
			return nil
		})
		if code != 0 || !wrapped || stderr != "" {
			t.Fatalf("clean stop got code=%d wrapped=%v stderr=%q", code, wrapped, stderr)
		}
		if loaded.LogicalConsumer != "orders.created" || loaded.Durable != "ORDERS_CREATED" || loaded.Generation != "g1" || loaded.Telemetry != nil {
			t.Fatalf("unexpected loaded config: %+v", loaded)
		}
	})

	t.Run("checks_wiring_and_context_before_loading", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		missingConfig := filepath.Join(t.TempDir(), "missing.yaml")
		for _, tc := range []struct {
			name     string
			ctx      context.Context
			spec     Subscriber[Config]
			wantLine string
		}{
			{"missing_wiring", canceled, Subscriber[Config]{}, "subscriber failed assembly_invalid\n"},
			{"canceled", canceled, spec, "orders subscriber failed startup_canceled\n"},
			{"expired", expired, spec, "orders subscriber failed startup_timeout\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var buf bytes.Buffer
				code := tc.spec.execute(tc.ctx, execEnv[Config]{
					defaultConfig: missingConfig,
					run: func(context.Context, Config) error {
						t.Fatal("runFn must not run when context is already done")
						return nil
					},
					stderr: &buf,
				})
				if code != 1 || buf.String() != tc.wantLine {
					t.Fatalf("got code=%d stderr=%q, want code=1 stderr=%q", code, buf.String(), tc.wantLine)
				}
			})
		}
	})
}

func TestStartupErrorClassification(t *testing.T) {
	spec := validSpec()
	expiredStartup, cancelStartup := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancelStartup()
	canceledParent, cancelParent := context.WithCancel(t.Context())
	cancelParent()

	err := classifyStartupError(t.Context(), expiredStartup, ErrAccess)
	if !errors.Is(err, ErrAccess) || !errors.Is(err, errStartup) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("access refused at internal deadline: %v", err)
	}
	for _, raw := range []error{postgres.ErrTarget, &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}, &pgconn.PgError{Code: pgerrcode.UndefinedColumn}} {
		if got := classifyAccessError(t.Context(), expiredStartup, raw); !errors.Is(got, ErrAccess) || !errors.Is(got, errStartup) || errors.Is(got, context.DeadlineExceeded) {
			t.Fatalf("classifyAccessError(%v) at startup deadline = %v, want ErrAccess+errStartup", raw, got)
		}
		if got := classifyAccessError(canceledParent, t.Context(), raw); !errors.Is(got, ErrAccess) || !errors.Is(got, context.Canceled) {
			t.Fatalf("classifyAccessError(%v) on cancel = %v, want ErrAccess+Canceled", raw, got)
		}
	}
	internalTimeout := classifyStartupError(t.Context(), expiredStartup, context.DeadlineExceeded)
	if !errors.Is(internalTimeout, errStartup) || errors.Is(internalTimeout, context.DeadlineExceeded) || spec.reason(internalTimeout) != "orders_subscriber_failed" {
		t.Fatalf("internal startup timeout = %v (reason %q)", internalTimeout, spec.reason(internalTimeout))
	}
	if got := classifyStartupError(t.Context(), expiredStartup, jetstream.ErrUnavailable); !errors.Is(got, jetstream.ErrUnavailable) || errors.Is(got, errStartup) {
		t.Fatalf("jetstream error at startup deadline = %v, want ErrUnavailable", got)
	}
	parentTimeout := classifyStartupError(expiredStartup, expiredStartup, context.DeadlineExceeded)
	if !errors.Is(parentTimeout, context.DeadlineExceeded) || spec.reason(parentTimeout) != "startup_timeout" {
		t.Fatalf("parent deadline = %v (reason %q)", parentTimeout, spec.reason(parentTimeout))
	}
}
