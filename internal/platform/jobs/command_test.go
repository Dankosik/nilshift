package jobs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
)

func isolateWorkerTelemetry(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	oteltest.SetLogOutput(t, io.Discard)
	otel.SetMeterProvider(noop.NewMeterProvider())
}

func writeTestPGFixture(t *testing.T) (addr, caPath, passPath string) {
	t.Helper()
	fix := postgrestest.WriteFixture(t, "worker-secret-pass-canary\n")
	return fix.Address, fix.CAFile, fix.PasswordFile
}

func writeWorkerYAML(t *testing.T, owner, addr, caPath, passPath, extra string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "worker.yaml")
	content := fmt.Sprintf(`Postgres:
  Address: %s
  Database: %s
  User: %s_worker
  PasswordFile: %s
  CAFile: %s
  MaxConns: 1
%s`, addr, owner, owner, passPath, caPath, extra)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAccessDiagnosticsUseOperationPhase(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	pool := postgrestest.ClosedPool(t)
	const query = "SELECT 'private_query' = $1"
	if err := CheckAccessFor(t.Context(), pool, "mail_source", query, "private_value"); err == nil {
		t.Fatal("access to closed pool succeeded")
	}
	if err := CheckAccess(t.Context(), pool, query, "private_value"); err == nil {
		t.Fatal("access to closed pool succeeded")
	}
	out := logs.String()
	if strings.Count(out, `"phase":"mail_source"`) != 1 || strings.Count(out, `"phase":"jobs_access"`) != 1 ||
		strings.Contains(out, "private_") {
		t.Fatalf("unexpected access diagnostics: %s", out)
	}
}

type batchConfig struct {
	Config `yaml:",inline"`
	Batch  int `yaml:"Batch"`
}

func (c *batchConfig) Validate() error {
	if c.Batch < 1 {
		return configerr.New("orders").Field("Batch", configerr.OutOfRange)
	}
	return nil
}

func TestCommandReportsPreparationDeadline(t *testing.T) {
	file := filepath.Join(t.TempDir(), "jobs.yaml")
	if err := os.WriteFile(file, []byte("Batch: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := Command[batchConfig]{
		Owner: "orders", ConfigFile: file,
		Prepare: func(startup context.Context, _ batchConfig, _ *proc.Scope) (Assemble, error) {
			<-startup.Done()
			return nil, startup.Err()
		},
	}
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		if code := cmd.execute(t.Context(), nil, &out); code != 1 || out.String() != "orders jobs failed startup_timeout\n" {
			t.Fatalf("exit %d message %q", code, out.String())
		}
	})
}

func TestCommandSharesStartupBudgetWithDiagnostics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cmd := Command[Config]{
			Owner:          "orders",
			StartupTimeout: time.Second,
			RunWithDiagnostics: func(ctx context.Context, _ Config, run func(context.Context, worker.BeforeIntake) error) error {
				<-time.After(250 * time.Millisecond)
				return run(ctx, nil)
			},
			Prepare: func(startup context.Context, _ Config, _ *proc.Scope) (Assemble, error) {
				<-startup.Done()
				return nil, startup.Err()
			},
		}
		start := time.Now()
		err := cmd.Run(t.Context(), Config{})
		if elapsed := time.Since(start); elapsed != time.Second || !errors.Is(err, worker.ErrStartupTimeout) {
			t.Fatalf("startup took %v, error %v", elapsed, err)
		}
	})
}

func TestCommandValidatesBeforeDiagnosticsAndPreparation(t *testing.T) {
	file := filepath.Join(t.TempDir(), "jobs.yaml")
	prepared := errors.New("prepared")
	var steps []string
	cmd := Command[batchConfig]{
		Owner: "orders", ConfigFile: file,
		RunWithDiagnostics: func(ctx context.Context, _ batchConfig, run func(context.Context, worker.BeforeIntake) error) error {
			steps = append(steps, "diagnostics")
			return run(ctx, nil)
		},
		Prepare: func(context.Context, batchConfig, *proc.Scope) (Assemble, error) {
			steps = append(steps, "prepare")
			return nil, prepared
		},
	}
	for _, batch := range []int{0, 1} {
		if err := os.WriteFile(file, []byte(fmt.Sprintf("Batch: %d\n", batch)), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, run := range []func() error{
			func() error { return cmd.serve(t.Context(), nil) },
			func() error { return cmd.Run(t.Context(), batchConfig{Batch: batch}) },
		} {
			steps = nil
			err := run()
			if batch == 0 {
				if !errors.Is(err, ErrConfig) || StartupReason(err) != "configuration_invalid component=orders field=Batch reason=out_of_range" || len(steps) != 0 {
					t.Fatalf("invalid batch: %v, steps %v", err, steps)
				}
			} else if !errors.Is(err, prepared) || strings.Join(steps, " ") != "diagnostics prepare" {
				t.Fatalf("valid batch: %v, steps %v", err, steps)
			}
		}
	}
}

type databaseOnly struct {
	Database postgres.Config `yaml:"Postgres"`
}

func (c databaseOnly) JobConfig() Config { return Config{Postgres: c.Database} }

func TestServeRejectsInvalidConfigAndNilHooks(t *testing.T) {
	if err := (Command[databaseOnly]{Owner: "test"}).serve(t.Context(), nil); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil run returned %v, want ErrRegistry", err)
	}
	conflicting := Command[Config]{
		Owner: "orders",
		Prepare: func(context.Context, Config, *proc.Scope) (Assemble, error) {
			t.Fatal("invalid command reached preparation")
			return nil, nil
		},
		Assemble: func(context.Context, *pgxpool.Pool, Config, *proc.Scope) (*Registry, error) {
			t.Fatal("invalid command reached assembly")
			return nil, nil
		},
	}
	if err := conflicting.serve(t.Context(), []string{"--unknown"}); !errors.Is(err, ErrRegistry) {
		t.Fatalf("conflicting Prepare+Assemble returned %v, want ErrRegistry", err)
	}
	if Prepared(nil) != nil {
		t.Fatal("Prepared(nil) returned non-nil Assemble")
	}
	if _, err := Prepared(func(context.Context, *proc.Scope) (Assemble, error) { return nil, nil })(t.Context(), nil, nil); !errors.Is(err, ErrRegistry) {
		t.Fatalf("Prepared nil assemble returned %v, want ErrRegistry", err)
	}

	cmd := Command[databaseOnly]{Owner: "test", Assemble: func(context.Context, *pgxpool.Pool, databaseOnly, *proc.Scope) (*Registry, error) { return nil, nil }}

	strayTelemetry := filepath.Join(t.TempDir(), "stray.yaml")
	if err := os.WriteFile(strayTelemetry, []byte("Postgres:\n  Address: 127.0.0.1:5432\nTelemetry:\n  Enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cmd.serve(t.Context(), []string{"-f", strayTelemetry}); !errors.Is(err, ErrConfig) {
		t.Fatalf("telemetry block on telemetry-free config returned %v, want ErrConfig", err)
	}

	validFile := filepath.Join(t.TempDir(), "valid.yaml")
	if err := os.WriteFile(validFile, []byte("Postgres:\n  Address: 127.0.0.1:5432\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	nilPrepared := cmd
	nilPrepared.Assemble = nil
	nilPrepared.Prepare = func(context.Context, databaseOnly, *proc.Scope) (Assemble, error) { return nil, nil }
	if err := nilPrepared.serve(t.Context(), []string{"-f", validFile}); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil prepared assembly returned %v, want ErrRegistry before pool setup", err)
	}
	bothDiagnosticsAndBefore := cmd
	bothDiagnosticsAndBefore.BeforeIntake = func(context.Context, func(context.Context) bool) error { return nil }
	bothDiagnosticsAndBefore.RunWithDiagnostics = func(context.Context, databaseOnly, func(context.Context, worker.BeforeIntake) error) error {
		t.Fatal("RunWithDiagnostics entered despite BeforeIntake conflict")
		return nil
	}
	if err := bothDiagnosticsAndBefore.Run(t.Context(), databaseOnly{}); !errors.Is(err, ErrRegistry) {
		t.Fatalf("RunWithDiagnostics + BeforeIntake returned %v, want ErrRegistry", err)
	}
	if err := bothDiagnosticsAndBefore.serve(t.Context(), []string{"--unknown"}); !errors.Is(err, ErrRegistry) {
		t.Fatalf("RunWithDiagnostics + BeforeIntake serve returned %v, want ErrRegistry before flags", err)
	}
	var emptyOwnerOut bytes.Buffer
	if code := (Command[Config]{}).execute(t.Context(), nil, &emptyOwnerOut); code != 1 || emptyOwnerOut.String() != "jobs failed job_registry_invalid\n" {
		t.Fatalf("empty owner execute: code=%d stderr=%q", code, emptyOwnerOut.String())
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	noEnter := Command[databaseOnly]{
		Owner: "test",
		Assemble: func(context.Context, *pgxpool.Pool, databaseOnly, *proc.Scope) (*Registry, error) {
			t.Fatal("run entered on canceled/expired context")
			return nil, nil
		},
	}
	if err := noEnter.serve(canceled, []string{"-f", validFile}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled serve returned %v, want context.Canceled", err)
	}
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	if err := noEnter.serve(expired, []string{"-f", validFile}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired serve returned %v, want context.DeadlineExceeded", err)
	}
}

func TestServeAllowsDisabledOrAbsentTelemetry(t *testing.T) {
	isolateWorkerTelemetry(t)
	addr, caPath, passPath := writeTestPGFixture(t)

	for _, tc := range []struct {
		name         string
		extra        string
		databaseOnly bool
	}{
		{name: "omitted"},
		{name: "disabled", extra: "Telemetry:\n  Enabled: false\n"},
		{name: "database_only", databaseOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, tc.extra)
			entered := false
			var err error
			if tc.databaseOnly {
				err = (Command[databaseOnly]{
					Owner: "orders",
					Assemble: func(_ context.Context, pool *pgxpool.Pool, _ databaseOnly, _ *proc.Scope) (*Registry, error) {
						entered = pool != nil
						return nil, nil
					},
				}).serve(t.Context(), []string{"-f", cfgFile})
			} else {
				err = (Command[Config]{
					Owner: "orders",
					Assemble: func(_ context.Context, pool *pgxpool.Pool, _ Config, _ *proc.Scope) (*Registry, error) {
						entered = pool != nil
						return nil, nil
					},
				}).serve(t.Context(), []string{"-f", cfgFile})
			}
			if !errors.Is(err, ErrRegistry) || !entered {
				t.Fatalf("%s returned %v, entered=%t", tc.name, err, entered)
			}
		})
	}
}

func TestExecuteRedactsStderrAndRejectsInvalidFlagsOrNilHooks(t *testing.T) {
	isolateWorkerTelemetry(t)
	addr, caPath, passPath := writeTestPGFixture(t)
	const secretMarker = "SECRET_CONFIG_CANARY_8842"

	invalidTelFile := writeWorkerYAML(t, "orders", addr, caPath, passPath,
		"Telemetry:\n  Enabled: true\n  Endpoint: https://"+secretMarker+".test:4318\n  CAFile: /"+secretMarker+"/ca.pem\n  SampleRatio: 1\n")
	invalidPGFile := writeWorkerYAML(t, "orders", addr, caPath, filepath.Join(t.TempDir(), secretMarker+"-missing-pass"), "")
	validFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")

	okRun := func(context.Context, *pgxpool.Pool, Config, *proc.Scope) (*Registry, error) { return nil, nil }

	for _, tc := range []struct {
		name       string
		configFile string
		args       []string
		run        func(context.Context, *pgxpool.Pool, Config, *proc.Scope) (*Registry, error)
		wantStderr string
	}{
		{"invalid_enabled_telemetry", validFile, []string{"-f", invalidTelFile}, okRun, "orders jobs failed configuration_invalid component=telemetry field=Endpoint reason=invalid\n"},
		{"invalid_postgres_config", validFile, []string{"-f", invalidPGFile}, okRun, "orders jobs failed configuration_invalid component=postgres field=PasswordFile reason=unreadable\n"},
		{"unknown_flag_name_redacted", validFile, []string{"--" + secretMarker + "=leak"}, okRun, "orders jobs failed configuration_invalid component=config reason=invalid_flags\n"},
		{"nil_run", "", nil, nil, "orders jobs failed job_registry_invalid\n"},
		{"access_failure_preserves_reason", validFile, []string{"-f", validFile}, func(context.Context, *pgxpool.Pool, Config, *proc.Scope) (*Registry, error) { return nil, ErrAccess }, "orders jobs failed job_access_check_failed\n"},
		{"drain_timeout_preserves_reason", validFile, []string{"-f", validFile}, func(_ context.Context, pool *pgxpool.Pool, _ Config, _ *proc.Scope) (*Registry, error) {
			t.Cleanup(pool.Close)
			return nil, fmt.Errorf("worker drain: %w", ErrDrainTimeout)
		}, "orders jobs failed job_drain_timeout\n"},
		{"startup_and_cleanup_report_both_causes", validFile, nil, func(_ context.Context, _ *pgxpool.Pool, _ Config, life *proc.Scope) (*Registry, error) {
			if err := life.OnClose(func(context.Context) error { return errors.New("private cleanup payload") }); err != nil {
				return nil, err
			}
			return nil, ErrAccess
		}, "orders jobs failed job_access_check_failed cleanup=cleanup_failed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			cmd := Command[Config]{Owner: "orders", ConfigFile: tc.configFile, Assemble: tc.run}
			code := cmd.execute(t.Context(), tc.args, &stderr)
			gotStderr := stderr.String()
			if code != 1 {
				t.Fatalf("execute returned %d, want 1 (stderr=%q)", code, gotStderr)
			}
			if gotStderr != tc.wantStderr {
				t.Fatalf("stderr = %q, want %q", gotStderr, tc.wantStderr)
			}
			for _, forbidden := range []string{secretMarker, "worker-secret-pass-canary", "flag provided", "Usage of"} {
				if strings.Contains(gotStderr, forbidden) {
					t.Fatalf("stderr leaked %q: %q", forbidden, gotStderr)
				}
			}
		})
	}
}

func TestMainSubprocessGuards(t *testing.T) {
	if os.Getenv("JOBS_CMD_TEST_MODE") == "main_with_unknown_flag" {
		origArgs := os.Args
		t.Cleanup(func() { os.Args = origArgs })
		cfgPath := os.Getenv("JOBS_CMD_TEST_CONFIG")
		os.Args = []string{"worker", "--" + os.Getenv("JOBS_CMD_TEST_MARKER") + "=leak"}
		Command[Config]{
			Owner:      "orders",
			ConfigFile: cfgPath,
			Assemble:   func(context.Context, *pgxpool.Pool, Config, *proc.Scope) (*Registry, error) { return nil, nil },
		}.Main()
		return
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	addr, caPath, passPath := writeTestPGFixture(t)
	validFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")
	const marker = "SECRET_SUBPROC_FLAG_CANARY"

	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestMainSubprocessGuards$")
	cmd.Env = append(os.Environ(),
		"JOBS_CMD_TEST_MODE=main_with_unknown_flag",
		"JOBS_CMD_TEST_CONFIG="+validFile,
		"JOBS_CMD_TEST_MARKER="+marker,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	if runErr == nil || cmd.ProcessState.ExitCode() != 1 {
		t.Fatalf("exited err=%v code=%d stderr=%q", runErr, cmd.ProcessState.ExitCode(), stderr.String())
	}
	const wantStderr = "orders jobs failed configuration_invalid component=config reason=invalid_flags\n"
	if stderr.String() != wantStderr {
		t.Fatalf("stderr = %q, want %q", stderr.String(), wantStderr)
	}
	if strings.Contains(stdout.String()+stderr.String(), marker) ||
		strings.Contains(stderr.String(), "flag provided") ||
		strings.Contains(stderr.String(), "Usage of") {
		t.Fatalf("leaked flag details: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}

func TestCommandReleasesPreparedClientsAfterFailure(t *testing.T) {
	isolateWorkerTelemetry(t)
	addr, ca, password := writeTestPGFixture(t)
	config := writeWorkerYAML(t, "orders", addr, ca, password, "")
	var order []string
	var deadline time.Time
	err := (Command[Config]{
		Owner: "orders",
		Prepare: func(ctx context.Context, _ Config, life *proc.Scope) (Assemble, error) {
			deadline, _ = ctx.Deadline()
			order = append(order, "prepare")
			if err := life.OnClose(func(context.Context) error { order = append(order, "client"); return nil }); err != nil {
				return nil, err
			}
			return func(ctx context.Context, _ *pgxpool.Pool, assemblyScope *proc.Scope) (*Registry, error) {
				if d, ok := ctx.Deadline(); !ok || !d.Equal(deadline) {
					t.Fatal("assembly restarted deadline")
				}
				if assemblyScope != life {
					t.Fatal("assembly used a different scope")
				}
				order = append(order, "assemble")
				if err := assemblyScope.OnClose(func(context.Context) error { order = append(order, "second"); return nil }); err != nil {
					return nil, err
				}
				return nil, ErrRegistry
			}, nil
		},
		CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error {
			if d, ok := ctx.Deadline(); !ok || !d.Equal(deadline) {
				t.Fatal("access restarted deadline")
			}
			order = append(order, "access")
			return nil
		},
	}).serve(t.Context(), []string{"-f", config})
	if !errors.Is(err, ErrRegistry) || strings.Join(order, " ") != "prepare access assemble second client" {
		t.Fatalf("startup %v, order %v", err, order)
	}
}

func TestManagedCheckAccessNormalizesTableAccessErrors(t *testing.T) {
	isolateWorkerTelemetry(t)
	fix := postgrestest.WriteFixture(t, "secret-pass\n")
	cfg := Config{Postgres: fix.Config("orders", "orders_worker")}
	permErr := &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}
	runCmd := func(t *testing.T, check func(cancel context.CancelFunc) func(context.Context, *pgxpool.Pool) error) error {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		return (Command[Config]{
			Owner:       "orders",
			CheckAccess: check(cancel),
			Assemble: func(context.Context, *pgxpool.Pool, Config, *proc.Scope) (*Registry, error) {
				t.Fatal("assembled after CheckAccess failure")
				return nil, nil
			},
		}).Run(ctx, cfg)
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"target", postgres.ErrTarget},
		{"insufficient_privilege", permErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := runCmd(t, func(context.CancelFunc) func(context.Context, *pgxpool.Pool) error {
				return func(context.Context, *pgxpool.Pool) error { return tc.err }
			}); !errors.Is(err, ErrAccess) {
				t.Fatalf("Command.Run = %v, want ErrAccess", err)
			}
		})
	}
	t.Run("canceled_during_check_access", func(t *testing.T) {
		err := runCmd(t, func(cancel context.CancelFunc) func(context.Context, *pgxpool.Pool) error {
			return func(context.Context, *pgxpool.Pool) error {
				cancel()
				return postgres.ErrTarget
			}
		})
		if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrAccess) {
			t.Fatalf("Command.Run(canceled) = %v, want ErrAccess+context.Canceled", err)
		}
	})
}
