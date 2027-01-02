package resendworker_test

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/proc"
)

type stubSender struct{}

func (stubSender) Send(context.Context, mail.Message) (mail.Receipt, error) {
	return mail.Receipt{Provider: "stub", MessageID: "msg-1"}, nil
}

func noopPrepareTx(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
	return mailworker.Cancel("noop"), nil
}

func validResendMailConfig(t *testing.T) (resend.Config, string) {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	keyPath := filepath.Join(dir, "api_key")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte("re_test_key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return resend.Config{
		BaseURL:    srv.URL,
		APIKeyFile: keyPath,
		CAFile:     caPath,
		From:       "Team <no-reply@example.test>",
	}, keyPath
}

func TestLocalValidationAndConfigStartup(t *testing.T) {
	pool := &pgxpool.Pool{}
	sender := stubSender{}

	t.Run("run_and_config_validation_order", func(t *testing.T) {
		if err := (resendworker.Local{}).RunWithConfig(t.Context(), pool, resendworker.Config{}); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("zero Local RunWithConfig = %v, want jobs.ErrRegistry", err)
		}
		checkCalls := 0
		src := resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error {
				checkCalls++
				return jobs.ErrAccess
			},
			PrepareTx: noopPrepareTx,
		}
		if err := src.RunWithConfig(t.Context(), pool, resendworker.Config{MaxWorkers: -1}); !errors.Is(err, jobs.ErrConfig) || errors.Is(err, resend.ErrConfig) {
			t.Fatalf("RunWithConfig with MaxWorkers=-1 returned %v, want rejection before sender setup", err)
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times for invalid MaxWorkers", checkCalls)
		}
		if err := src.Run(t.Context(), pool, sender, 0, time.Second); !errors.Is(err, jobs.ErrAccess) || checkCalls != 1 {
			t.Fatalf("Local.Run access failure = %v (checkCalls=%d), want jobs.ErrAccess and 1", err, checkCalls)
		}
	})

	t.Run("run_with_config_validates_mail_before_check_access", func(t *testing.T) {
		mailCfg, keyPath := validResendMailConfig(t)
		checkCalls := 0
		src := resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error {
				checkCalls++
				return jobs.ErrAccess
			},
			PrepareTx: noopPrepareTx,
		}
		badCfg := resendworker.Config{
			Mail: resend.Config{
				BaseURL:    "http://127.0.0.1:8080",
				APIKeyFile: keyPath,
				From:       "Team <no-reply@example.test>",
			},
		}
		err := src.RunWithConfig(t.Context(), pool, badCfg)
		if !errors.Is(err, jobs.ErrConfig) || !errors.Is(err, resend.ErrConfig) || checkCalls != 0 {
			t.Fatalf("invalid mail config = %v (checkCalls=%d), want both config errors and zero access checks", err, checkCalls)
		}
		if got := jobs.StartupReason(fmt.Errorf("private URL %s: %w", badCfg.Mail.BaseURL, err)); got != "configuration_invalid component=resend field=BaseURL reason=invalid" {
			t.Fatalf("unexpected startup diagnostic %q", got)
		}
		validCfg := resendworker.Config{Mail: mailCfg, MaxWorkers: 11}
		if err := src.RunWithConfig(t.Context(), pool, validCfg); !errors.Is(err, jobs.ErrAccess) || checkCalls != 1 {
			t.Fatalf("valid mail config = %v (checkCalls=%d), want jobs.ErrAccess and 1", err, checkCalls)
		}
	})

	t.Run("prepare_registration_and_command", func(t *testing.T) {
		mailCfg, _ := validResendMailConfig(t)
		validCfg := resendworker.Config{Mail: mailCfg, MaxWorkers: 3}
		src := resendworker.Local{
			CheckAccess:  func(context.Context, *pgxpool.Pool) error { return nil },
			PrepareTx:    noopPrepareTx,
			BeforeIntake: func(context.Context, func(context.Context) bool) error { return nil },
		}
		if cmd := src.Command("invitations", "mail.yaml"); cmd.Prepare == nil || cmd.BeforeIntake == nil {
			t.Fatalf("valid command missing Prepare=%v or BeforeIntake=%v", cmd.Prepare != nil, cmd.BeforeIntake != nil)
		}
		if _, err := src.PrepareRegistration(validCfg, nil); !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("PrepareRegistration(nil scope) = %v, want proc.ErrRegistration", err)
		}
		var reg jobs.Registration
		resources, err := proc.Assemble(func(scope *proc.Scope) error {
			var prepErr error
			reg, prepErr = src.PrepareRegistration(validCfg, scope)
			return prepErr
		})
		if err != nil || reg == nil {
			t.Fatalf("PrepareRegistration(valid) = (%v, %v)", reg != nil, err)
		}
		t.Cleanup(func() {
			closeCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
			defer stop()
			if err := resources.Close(closeCtx); err != nil {
				t.Error(err)
			}
		})
		r := jobs.NewRegistry()
		if err := reg(r, pool); err != nil {
			t.Fatalf("registration failed: %v", err)
		}
		if err := r.Validate(); err != nil {
			t.Fatalf("registered resend worker invalid: %v", err)
		}
	})

	t.Run("prepare_assemble_and_cancellation", func(t *testing.T) {
		mailCfg, _ := validResendMailConfig(t)
		validCfg := resendworker.Config{Mail: mailCfg, MaxWorkers: 2}
		src := resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
			PrepareTx:   noopPrepareTx,
		}
		if _, err := (resendworker.Local{}).Prepare(t.Context(), validCfg, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("zero Local Prepare = %v, want jobs.ErrRegistry", err)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := src.Prepare(canceled, validCfg, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("Prepare(canceled) = %v, want context.Canceled", err)
		}
		var assemble jobs.Assemble
		resources, err := proc.Assemble(func(scope *proc.Scope) error {
			var prepErr error
			assemble, prepErr = src.Prepare(t.Context(), validCfg, scope)
			return prepErr
		})
		if err != nil || assemble == nil {
			t.Fatalf("Prepare(valid) = (%v, %v)", assemble != nil, err)
		}
		t.Cleanup(func() {
			closeCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
			defer stop()
			if err := resources.Close(closeCtx); err != nil {
				t.Error(err)
			}
		})
		r, err := assemble(t.Context(), pool, nil)
		if err != nil {
			t.Fatalf("assemble() = %v", err)
		}
		if err := r.Validate(); err != nil {
			t.Fatalf("assembled resend worker invalid: %v", err)
		}
	})
}
