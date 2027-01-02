package worker_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
)

type cliConfig struct {
	Limit int `yaml:"Limit"`
}

func (c *cliConfig) Validate() error {
	if c.Limit < 1 {
		return configerr.New("orders").Field("Limit", configerr.OutOfRange)
	}
	return nil
}

type slowYAMLConfig struct {
	Limit int `yaml:"Limit"`
}

func (*slowYAMLConfig) Validate() error {
	time.Sleep(2 * time.Second)
	return nil
}

func TestCommandValidationRunAndBudgetedServe(t *testing.T) {
	t.Run("validate_precedes_context_and_config_loading", func(t *testing.T) {
		wantErr := errors.New("bad_wiring")
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		cmd := worker.Command[cliConfig]{
			Label:      "orders worker",
			ConfigFile: filepath.Join(t.TempDir(), "missing.yaml"),
			Validate:   func() error { return wantErr },
			RunValidated: func(context.Context, cliConfig) error {
				t.Fatal("entered RunValidated despite Validate error")
				return nil
			},
		}
		if err := cmd.Run(canceled, cliConfig{}); !errors.Is(err, wantErr) {
			t.Fatalf("Run = %v, want %v", err, wantErr)
		}
		if err := cmd.Serve(canceled, nil); !errors.Is(err, wantErr) {
			t.Fatalf("Serve = %v, want %v", err, wantErr)
		}
	})

	t.Run("rejects_negative_timeout_and_nil_run", func(t *testing.T) {
		if err := (worker.Command[cliConfig]{}).Run(t.Context(), cliConfig{Limit: 1}); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("nil RunValidated = %v, want ErrAssembly", err)
		}
		neg := worker.Command[cliConfig]{
			StartupTimeout: -time.Second,
			RunValidated:   func(context.Context, cliConfig) error { return nil },
		}
		if err := neg.Run(t.Context(), cliConfig{Limit: 1}); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("negative StartupTimeout = %v, want ErrAssembly", err)
		}
	})

	t.Run("run_checks_context_before_validate_and_wraps_config_error", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		var ran bool
		cmd := worker.Command[cliConfig]{
			StartupTimeout: time.Second,
			RunValidated: func(ctx context.Context, cfg cliConfig) error {
				ran = true
				startup, stop := worker.StartupContext(ctx)
				defer stop()
				if _, ok := startup.Deadline(); !ok || cfg.Limit != 3 {
					t.Fatalf("missing startup budget or cfg=%+v", cfg)
				}
				return nil
			},
		}
		if err := cmd.Run(canceled, cliConfig{Limit: 0}); !errors.Is(err, context.Canceled) || errors.Is(err, worker.ErrConfig) || ran {
			t.Fatalf("canceled Run = %v ran=%t, want context.Canceled", err, ran)
		}
		err := cmd.Run(t.Context(), cliConfig{Limit: 0})
		d, ok := configerr.Details(err)
		if !errors.Is(err, worker.ErrConfig) || !ok || d.Component != "orders" || d.Field != "Limit" || d.Reason != "out_of_range" || ran {
			t.Fatalf("invalid Run = %v details=%+v ran=%t", err, d, ran)
		}
		if err := cmd.Run(t.Context(), cliConfig{Limit: 3}); err != nil || !ran {
			t.Fatalf("valid Run = %v ran=%t", err, ran)
		}
	})

	t.Run("serve_bounds_yaml_load_inside_startup_budget", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "slow.yaml")
		if err := os.WriteFile(file, []byte("Limit: 5\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		synctest.Test(t, func(t *testing.T) {
			cmd := worker.Command[slowYAMLConfig]{
				Label:          "orders worker",
				ConfigFile:     file,
				StartupTimeout: time.Second,
				RunValidated: func(context.Context, slowYAMLConfig) error {
					t.Fatal("RunValidated entered after startup budget expired during LoadConfig")
					return nil
				},
			}
			err := cmd.Serve(t.Context(), nil)
			if !errors.Is(err, worker.ErrStartupTimeout) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expired LoadConfig Serve = %v, want ErrStartupTimeout without DeadlineExceeded", err)
			}
		})
		synctest.Test(t, func(t *testing.T) {
			var remaining time.Duration
			cmd := worker.Command[slowYAMLConfig]{
				Label:          "orders worker",
				ConfigFile:     file,
				StartupTimeout: 3 * time.Second,
				RunValidated: func(ctx context.Context, cfg slowYAMLConfig) error {
					startup, stop := worker.StartupContext(ctx)
					defer stop()
					deadline, ok := startup.Deadline()
					if !ok || cfg.Limit != 5 {
						t.Fatalf("missing deadline or cfg=%+v", cfg)
					}
					remaining = time.Until(deadline)
					return nil
				},
			}
			if err := cmd.Serve(t.Context(), nil); err != nil || remaining != time.Second {
				t.Fatalf("budgeted Serve = %v remaining=%v, want nil and 1s", err, remaining)
			}
		})
	})

	t.Run("execute_hooks_and_failure_reporting", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "ok.yaml")
		if err := os.WriteFile(file, []byte("Limit: 2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var events []string
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var stderr bytes.Buffer
		cmd := worker.Command[cliConfig]{
			Label:      "orders worker",
			ConfigFile: file,
			OnStop:     func() { events = append(events, "stopping") },
			OnDrained:  func(context.Context) { events = append(events, "drained") },
			RunValidated: func(context.Context, cliConfig) error {
				cancel()
				return nil
			},
		}
		if code := cmd.Execute(ctx, nil, &stderr); code != 0 || stderr.Len() != 0 || strings.Join(events, ",") != "stopping,drained" {
			t.Fatalf("clean Execute: code=%d stderr=%q events=%v", code, stderr.String(), events)
		}

		events = nil
		stderr.Reset()
		cmd.RunValidated = func(context.Context, cliConfig) error {
			return &proc.StartupError{Primary: worker.ErrStartupTimeout, Cleanup: proc.ErrCleanup}
		}
		if code := cmd.Execute(t.Context(), nil, &stderr); code != 1 || len(events) != 0 ||
			stderr.String() != "orders worker failed startup_timeout cleanup=cleanup_failed\n" {
			t.Fatalf("failed Execute: code=%d stderr=%q events=%v", code, stderr.String(), events)
		}
	})
}
