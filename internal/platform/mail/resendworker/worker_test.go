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
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailenqueue"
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

func TestLocalValidationAndConfigStartup(t *testing.T) {
	pool := &pgxpool.Pool{}
	sender := stubSender{}

	t.Run("missing_callbacks_rejected_before_check_access", func(t *testing.T) {
		checkCalls := 0
		countingCheck := func(context.Context, *pgxpool.Pool) error {
			checkCalls++
			return nil
		}
		for name, local := range map[string]resendworker.Local{
			"zero_value":           {},
			"missing_prepare_tx":   {CheckAccess: countingCheck},
			"missing_check_access": {PrepareTx: noopPrepareTx},
		} {
			if err := local.Run(t.Context(), pool, sender, 1, time.Second); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s Run = %v, want jobs.ErrRegistry", name, err)
			}
			if err := local.RunWithConfig(t.Context(), pool, resendworker.Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s RunWithConfig = %v, want jobs.ErrRegistry", name, err)
			}
			if err := local.Command("test", "").Run(t.Context(), resendworker.Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s Command.Run = %v, want jobs.ErrRegistry", name, err)
			}
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times when callbacks were incomplete", checkCalls)
		}
	})

	t.Run("invalid_inputs_rejected_before_check_access", func(t *testing.T) {
		checkCalls := 0
		src := resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error {
				checkCalls++
				return jobs.ErrAccess
			},
			PrepareTx: noopPrepareTx,
		}
		for _, tc := range []struct {
			name        string
			pool        *pgxpool.Pool
			sender      mailworker.Sender
			sendTimeout time.Duration
		}{
			{"nil_pool", nil, sender, time.Second},
			{"nil_sender", pool, nil, time.Second},
			{"excessive_send_timeout", pool, sender, 8 * time.Second},
		} {
			if err := src.Run(t.Context(), tc.pool, tc.sender, 1, tc.sendTimeout); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s Run = %v, want jobs.ErrRegistry", tc.name, err)
			}
		}
		for _, invalid := range []int{-1, river.QueueNumWorkersMax + 1} {
			if err := src.Run(t.Context(), pool, sender, invalid, time.Second); !errors.Is(err, jobs.ErrConfig) {
				t.Errorf("Run with MaxWorkers=%d returned %v, want jobs.ErrConfig", invalid, err)
			}
			if err := src.RunWithConfig(t.Context(), pool, resendworker.Config{MaxWorkers: invalid}); !errors.Is(err, jobs.ErrConfig) || errors.Is(err, resend.ErrConfig) {
				t.Errorf("RunWithConfig with MaxWorkers=%d returned %v, want rejection before sender setup", invalid, err)
			}
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := src.Run(canceled, pool, sender, 1, time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Run = %v, want context.Canceled", err)
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times for invalid inputs", checkCalls)
		}
	})

	t.Run("startup_access_uses_timeout_and_preserves_parent_cancel", func(t *testing.T) {
		var sawDeadline bool
		var remaining time.Duration
		src := resendworker.Local{
			CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error {
				deadline, ok := ctx.Deadline()
				sawDeadline = ok
				remaining = time.Until(deadline)
				return jobs.ErrAccess
			},
			PrepareTx: noopPrepareTx,
		}
		if err := src.Run(t.Context(), pool, sender, 0, 2*time.Second); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("source access failure = %v, want jobs.ErrAccess", err)
		}
		if !sawDeadline || remaining <= 0 || remaining > 5*time.Second {
			t.Fatalf("unexpected startup access deadline: ok=%v remaining=%v", sawDeadline, remaining)
		}
		parent, cancel := context.WithCancel(t.Context())
		cancelSrc := resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error {
				cancel()
				return jobs.ErrAccess
			},
			PrepareTx: noopPrepareTx,
		}
		if err := cancelSrc.Run(parent, pool, sender, 1, time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("parent cancellation during source access = %v, want context.Canceled", err)
		}
	})

	t.Run("run_with_config_validates_mail_before_check_access", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		defer srv.Close()
		dir := t.TempDir()
		caPath := filepath.Join(dir, "ca.crt")
		keyPath := filepath.Join(dir, "api_key")
		if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyPath, []byte("re_test_key\n"), 0o600); err != nil {
			t.Fatal(err)
		}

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
		validCfg := resendworker.Config{
			Mail: resend.Config{
				BaseURL:    srv.URL,
				APIKeyFile: keyPath,
				CAFile:     caPath,
				From:       "Team <no-reply@example.test>",
			},
			MaxWorkers: 11,
		}
		if err := src.RunWithConfig(t.Context(), pool, validCfg); !errors.Is(err, jobs.ErrAccess) || checkCalls != 1 {
			t.Fatalf("valid mail config = %v (checkCalls=%d), want jobs.ErrAccess and 1", err, checkCalls)
		}
	})

	t.Run("prepare_registration_and_context_precedence", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		defer srv.Close()
		dir := t.TempDir()
		caPath := filepath.Join(dir, "ca.crt")
		keyPath := filepath.Join(dir, "api_key")
		if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyPath, []byte("re_test_key\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		validCfg := resendworker.Config{
			Mail: resend.Config{
				BaseURL:    srv.URL,
				APIKeyFile: keyPath,
				CAFile:     caPath,
				From:       "Team <no-reply@example.test>",
			},
			MaxWorkers: 3,
		}
		src := resendworker.Local{
			CheckAccess:  func(context.Context, *pgxpool.Pool) error { return nil },
			PrepareTx:    noopPrepareTx,
			BeforeIntake: func(context.Context, func(context.Context) bool) error { return nil },
		}
		if cmd := src.Command("invitations", "mail.yaml"); cmd.Prepare == nil || cmd.BeforeIntake == nil {
			t.Fatalf("valid command missing Prepare=%v or BeforeIntake=%v", cmd.Prepare != nil, cmd.BeforeIntake != nil)
		}
		if _, err := (resendworker.Local{}).PrepareRegistration(validCfg, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("invalid local PrepareRegistration = %v, want jobs.ErrRegistry", err)
		}
		if _, err := src.PrepareRegistration(validCfg, nil); !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("PrepareRegistration(nil scope) = %v, want proc.ErrRegistration", err)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := src.Prepare(canceled, resendworker.Config{}, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("Prepare(canceled) = %v, want context.Canceled", err)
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
	})
}
