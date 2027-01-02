package smtpworker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
	"example.com/backend/internal/platform/mail/smtpworker"
)

func TestLocalRejectsInvalidSetupBeforePool(t *testing.T) {
	local := smtpworker.Local{
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		PrepareTx: func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("revoked"), nil
		},
	}
	for _, tc := range []struct {
		name    string
		local   smtpworker.Local
		cfg     smtpworker.Config
		want    error
		invalid bool
	}{
		{"zero_value", smtpworker.Local{}, smtpworker.Config{}, jobs.ErrRegistry, true},
		{"missing_access", smtpworker.Local{PrepareTx: local.PrepareTx}, smtpworker.Config{}, jobs.ErrRegistry, true},
		{"missing_source", smtpworker.Local{CheckAccess: local.CheckAccess}, smtpworker.Config{}, jobs.ErrRegistry, true},
		{"workers", local, smtpworker.Config{MaxWorkers: -1, SMTP: smtp.Config{Host: "relay.example.test", From: "sender@example.test"}}, jobs.ErrConfig, false},
		{"smtp", local, smtpworker.Config{}, smtp.ErrConfig, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := tc.local.Command("orders", "mail.yaml")
			if tc.invalid {
				if cmd.Prepare != nil || cmd.Assemble != nil {
					t.Fatalf("invalid local produced runnable command Prepare=%v Assemble=%v", cmd.Prepare != nil, cmd.Assemble != nil)
				}
				canceled, cancel := context.WithCancel(t.Context())
				cancel()
				if err := cmd.Run(canceled, tc.cfg); !errors.Is(err, jobs.ErrRegistry) {
					t.Fatalf("invalid command with canceled ctx returned %v, want jobs.ErrRegistry", err)
				}
			}
			if err := cmd.Run(t.Context(), tc.cfg); !errors.Is(err, tc.want) {
				t.Fatalf("startup returned %v, want %v", err, tc.want)
			}
		})
	}
}

func TestLocalRunBeforeIntakeAndRegistration(t *testing.T) {
	srv := smtptest.Start(t, smtptest.STARTTLS, "")
	validCfg := smtpworker.Config{
		MaxWorkers: 2,
		SMTP: smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.Port,
			CAFile:               srv.CAFile,
			From:                 "sender@example.test",
			RequestTimeoutMillis: 2000,
		},
	}
	checkCalls := 0
	local := smtpworker.Local{
		CheckAccess: func(context.Context, *pgxpool.Pool) error {
			checkCalls++
			return jobs.ErrAccess
		},
		PrepareTx: func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("revoked"), nil
		},
		BeforeIntake: func(context.Context, func(context.Context) bool) error { return nil },
	}
	cmd := local.Command("orders", "mail.yaml")
	if cmd.Prepare == nil || cmd.BeforeIntake == nil {
		t.Fatalf("valid command missing Prepare=%v or BeforeIntake=%v", cmd.Prepare != nil, cmd.BeforeIntake != nil)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	pool := &pgxpool.Pool{}
	if err := (smtpworker.Local{}).Run(canceled, pool, validCfg); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("invalid Run(canceled) = %v, want jobs.ErrRegistry", err)
	}
	if err := local.Run(canceled, pool, validCfg); !errors.Is(err, context.Canceled) || checkCalls != 0 {
		t.Fatalf("valid Run(canceled) = %v (checkCalls=%d), want context.Canceled", err, checkCalls)
	}
	if err := local.Run(t.Context(), pool, smtpworker.Config{}); !errors.Is(err, jobs.ErrConfig) || !errors.Is(err, smtp.ErrConfig) || checkCalls != 0 {
		t.Fatalf("Run(invalid cfg) = %v (checkCalls=%d), want jobs.ErrConfig+smtp.ErrConfig", err, checkCalls)
	}
	if err := local.Run(t.Context(), pool, validCfg); !errors.Is(err, jobs.ErrAccess) || checkCalls != 1 {
		t.Fatalf("Run(valid cfg) = %v (checkCalls=%d), want jobs.ErrAccess and 1", err, checkCalls)
	}

	reg, err := local.PrepareRegistration(validCfg)
	if err != nil || reg == nil {
		t.Fatalf("PrepareRegistration(valid) = (%v, %v)", reg != nil, err)
	}
	r := jobs.NewRegistry()
	if err := reg(r, pool); err != nil {
		t.Fatalf("registration failed: %v", err)
	}
	if err := r.Validate(); err != nil {
		t.Fatalf("registered smtp worker invalid: %v", err)
	}
	r.SetStopBudget(time.Second, 2*time.Second)
	if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("expected drain reserve enforcement, got %v", err)
	}
	dup := jobs.NewRegistry()
	if err := reg(dup, pool); err != nil {
		t.Fatal(err)
	}
	jobs.DeclareKind[mailenqueue.Args](dup, "other")
	if err := dup.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("expected mail_send_v1 binding conflict, got %v", err)
	}
}
