package mailworker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
)

func validLocalSource(checkAccess func(context.Context, *pgxpool.Pool) error) mailworker.LocalSource {
	if checkAccess == nil {
		checkAccess = func(context.Context, *pgxpool.Pool) error { return nil }
	}
	return mailworker.LocalSource{
		CheckAccess: checkAccess,
		PrepareTx: func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("noop"), nil
		},
	}
}

func TestLocalSourceValidationAndRegistration(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	valid := validLocalSource(nil)

	for name, src := range map[string]mailworker.LocalSource{
		"zero_value":     {},
		"missing_access": {PrepareTx: valid.PrepareTx},
		"missing_source": {CheckAccess: valid.CheckAccess},
	} {
		t.Run("invalid_source/"+name, func(t *testing.T) {
			if src.Valid() {
				t.Fatalf("%s reported Valid() = true", name)
			}
			openCalls := 0
			reg, err := mailworker.PrepareLocalRegistration(src, func() (mailworker.LocalWorker, error) {
				openCalls++
				return mailworker.LocalWorker{Sender: stubSender{}}, nil
			})
			if reg != nil || !errors.Is(err, jobs.ErrRegistry) || openCalls != 0 {
				t.Fatalf("PrepareLocalRegistration = (%v, %v) openCalls=%d, want ErrRegistry and 0 calls", reg != nil, err, openCalls)
			}
		})
	}

	if reg, err := mailworker.PrepareLocalRegistration(valid, nil); reg != nil || !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("PrepareLocalRegistration(nil open) = (%v, %v), want ErrRegistry", reg != nil, err)
	}

	openErr := errors.New("open failed")
	if reg, err := mailworker.PrepareLocalRegistration(valid, func() (mailworker.LocalWorker, error) {
		return mailworker.LocalWorker{}, openErr
	}); reg != nil || !errors.Is(err, openErr) {
		t.Fatalf("PrepareLocalRegistration(openErr) = (%v, %v), want %v", reg != nil, err, openErr)
	}

	for _, tc := range []struct {
		name    string
		spec    mailworker.LocalWorker
		wantErr error
	}{
		{"nil_sender", mailworker.LocalWorker{}, jobs.ErrRegistry},
		{"typed_nil_sender", mailworker.LocalWorker{Sender: (*pointerSender)(nil)}, jobs.ErrRegistry},
		{"negative_delivery_age", mailworker.LocalWorker{Sender: stubSender{}, MaxDeliveryAge: -time.Second}, jobs.ErrRegistry},
		{"negative_send_timeout", mailworker.LocalWorker{Sender: stubSender{}, SendTimeout: -time.Millisecond}, jobs.ErrRegistry},
		{"excessive_send_timeout", mailworker.LocalWorker{Sender: stubSender{}, SendTimeout: 8 * time.Second}, jobs.ErrRegistry},
		{"negative_workers", mailworker.LocalWorker{Sender: stubSender{}, MaxWorkers: -1}, jobs.ErrConfig},
		{"excessive_workers", mailworker.LocalWorker{Sender: stubSender{}, MaxWorkers: river.QueueNumWorkersMax + 1}, jobs.ErrConfig},
	} {
		t.Run("invalid_spec/"+tc.name, func(t *testing.T) {
			if reg, err := valid.Registration(tc.spec); reg != nil || !errors.Is(err, tc.wantErr) {
				t.Fatalf("Registration(%s) = (%v, %v), want %v", tc.name, reg != nil, err, tc.wantErr)
			}
		})
	}

	extraCalls := 0
	reg, err := mailworker.PrepareLocalRegistration(valid, func() (mailworker.LocalWorker, error) {
		return mailworker.LocalWorker{
			Sender:      stubSender{},
			MaxWorkers:  0,
			SendTimeout: 2 * time.Second,
			Register: func(r *jobs.Registry, gotPool *pgxpool.Pool) error {
				extraCalls++
				if r == nil || gotPool != pool {
					return errors.New("unexpected registry or pool")
				}
				return nil
			},
		}, nil
	})
	if err != nil || reg == nil {
		t.Fatalf("valid PrepareLocalRegistration = (%v, %v)", reg != nil, err)
	}
	if err := reg(nil, pool); !errors.Is(err, jobs.ErrRegistry) || extraCalls != 0 {
		t.Fatalf("reg(nil, pool) = %v (extraCalls=%d), want ErrRegistry and 0 calls", err, extraCalls)
	}
	if err := reg(jobs.NewRegistry(), nil); !errors.Is(err, jobs.ErrRegistry) || extraCalls != 0 {
		t.Fatalf("reg(r, nil) = %v (extraCalls=%d), want ErrRegistry and 0 calls", err, extraCalls)
	}

	r := jobs.NewRegistry()
	if err := reg(r, pool); err != nil || extraCalls != 1 {
		t.Fatalf("reg(r, pool) = %v (extraCalls=%d), want nil and 1", err, extraCalls)
	}
	if err := r.Validate(); err != nil {
		t.Fatalf("registered mailworker registry invalid: %v", err)
	}
	jobs.DeclareKind[mailenqueue.Args](r, "other")
	if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("conflicting mail job queue should fail validation, got %v", err)
	}

	extraErr := errors.New("extra registration failed")
	failingExtra, err := valid.Registration(mailworker.LocalWorker{
		Sender: stubSender{},
		Register: func(*jobs.Registry, *pgxpool.Pool) error {
			return extraErr
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := failingExtra(jobs.NewRegistry(), pool); !errors.Is(err, extraErr) {
		t.Fatalf("extra register error = %v, want %v", err, extraErr)
	}
}

func TestLocalAssembleCommandAndRun(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	valid := validLocalSource(func(context.Context, *pgxpool.Pool) error {
		return jobs.ErrAccess
	})
	valid.BeforeIntake = func(context.Context, func(context.Context) bool) error { return nil }

	t.Run("prepare_local_assemble_precedence", func(t *testing.T) {
		prepareCalls := 0
		if _, err := mailworker.PrepareLocalAssemble(canceled, mailworker.LocalSource{}, func() (jobs.Registration, error) {
			prepareCalls++
			return nil, nil
		}); !errors.Is(err, jobs.ErrRegistry) || prepareCalls != 0 {
			t.Fatalf("invalid source with canceled ctx returned %v (calls=%d), want ErrRegistry", err, prepareCalls)
		}
		if _, err := mailworker.PrepareLocalAssemble(t.Context(), valid, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil prepare returned %v, want ErrRegistry", err)
		}
		if _, err := mailworker.PrepareLocalAssemble(canceled, valid, func() (jobs.Registration, error) {
			prepareCalls++
			return nil, nil
		}); !errors.Is(err, context.Canceled) || prepareCalls != 0 {
			t.Fatalf("valid source with canceled ctx returned %v (calls=%d), want context.Canceled", err, prepareCalls)
		}
		if _, err := mailworker.PrepareLocalAssemble(t.Context(), valid, func() (jobs.Registration, error) {
			return nil, nil
		}); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil registration returned %v, want ErrRegistry", err)
		}
		assemble, err := mailworker.PrepareLocalAssemble(t.Context(), valid, func() (jobs.Registration, error) {
			return valid.Registration(mailworker.LocalWorker{Sender: stubSender{}})
		})
		if err != nil || assemble == nil {
			t.Fatalf("valid PrepareLocalAssemble = (%v, %v)", assemble != nil, err)
		}
		if _, err := assemble(canceled, pool, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("assemble with canceled ctx returned %v, want context.Canceled", err)
		}
		r, err := assemble(t.Context(), pool, nil)
		if err != nil || r == nil || r.Validate() != nil {
			t.Fatalf("assemble with live ctx = (%v, %v)", r != nil, err)
		}
	})

	t.Run("local_command_wiring", func(t *testing.T) {
		noop := func(jobs.Config, *proc.Scope) (jobs.Registration, error) {
			return valid.Registration(mailworker.LocalWorker{Sender: stubSender{}})
		}
		badCmd := mailworker.LocalCommand("orders", "missing.yaml", mailworker.LocalSource{}, noop)
		if badCmd.Prepare != nil || badCmd.Assemble != nil {
			t.Fatalf("invalid source produced runnable command")
		}
		if err := badCmd.Run(canceled, jobs.Config{}); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("badCmd.Run(canceled) = %v, want ErrRegistry", err)
		}
		nilPrepareCmd := mailworker.LocalCommand[jobs.Config]("orders", "missing.yaml", valid, nil)
		if nilPrepareCmd.Prepare != nil || nilPrepareCmd.Assemble != nil {
			t.Fatalf("nil prepare produced runnable command")
		}
		goodCmd := mailworker.LocalCommand("orders", "mail.yaml", valid, noop)
		if goodCmd.Prepare == nil || goodCmd.BeforeIntake == nil || goodCmd.Owner != "orders" || goodCmd.ConfigFile != "mail.yaml" {
			t.Fatalf("unexpected goodCmd wiring: owner=%q file=%q prepare=%v before=%v",
				goodCmd.Owner, goodCmd.ConfigFile, goodCmd.Prepare != nil, goodCmd.BeforeIntake != nil)
		}
	})

	t.Run("run_local_helpers", func(t *testing.T) {
		if err := mailworker.RunLocalWithConfig(canceled, pool, mailworker.LocalSource{}, func(*proc.Scope) (jobs.Registration, error) {
			return nil, nil
		}); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("RunLocalWithConfig(invalid source) = %v, want ErrRegistry", err)
		}
		if err := mailworker.RunLocalWithConfig(t.Context(), pool, valid, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("RunLocalWithConfig(nil prepare) = %v, want ErrRegistry", err)
		}
		prepareCalls := 0
		if err := mailworker.RunLocalWithConfig(canceled, pool, valid, func(*proc.Scope) (jobs.Registration, error) {
			prepareCalls++
			return nil, nil
		}); !errors.Is(err, context.Canceled) || prepareCalls != 0 {
			t.Fatalf("RunLocalWithConfig(canceled) = %v (calls=%d), want context.Canceled", err, prepareCalls)
		}
		if err := mailworker.RunLocalWithConfig(t.Context(), pool, valid, func(*proc.Scope) (jobs.Registration, error) {
			return valid.Registration(mailworker.LocalWorker{Sender: stubSender{}})
		}); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("RunLocalWithConfig(valid) = %v, want ErrAccess", err)
		}
		if err := mailworker.RunLocal(canceled, pool, mailworker.LocalSource{}, mailworker.LocalWorker{Sender: stubSender{}}); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("RunLocal(invalid source) = %v, want ErrRegistry", err)
		}
		if err := mailworker.RunLocal(canceled, pool, valid, mailworker.LocalWorker{Sender: stubSender{}}); !errors.Is(err, context.Canceled) {
			t.Fatalf("RunLocal(canceled) = %v, want context.Canceled", err)
		}
		if err := mailworker.RunLocal(t.Context(), pool, valid, mailworker.LocalWorker{Sender: stubSender{}}); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("RunLocal(valid) = %v, want ErrAccess", err)
		}
	})
}
