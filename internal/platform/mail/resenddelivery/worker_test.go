package resenddelivery_test

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/resendhook"
)

func noopCheckAccess(context.Context, *pgxpool.Pool) error { return nil }

func noopPrepareTx(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
	return mailworker.Cancel("noop"), nil
}

func validTrackedConfig(t *testing.T) resenddelivery.Config {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	apiKeyPath := filepath.Join(dir, "api.key")
	recipientKeyPath := filepath.Join(dir, "recipient.key")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(apiKeyPath, []byte("re_test_key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(recipientKeyPath, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	return resenddelivery.Config{
		Mail: resend.Config{
			BaseURL:    srv.URL,
			APIKeyFile: apiKeyPath,
			CAFile:     caPath,
			From:       "Team <no-reply@example.test>",
		},
		MaxWorkers: 2,
		Source: resendhook.Source{
			SourceID:          "resend:test:orders",
			RecipientKeyFiles: map[string]string{"v1": recipientKeyPath},
		},
	}
}

func TestLocalCommandFailsFastBeforeConfigAndContext(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for name, local := range map[string]resenddelivery.Local{
		"zero_value":     {},
		"missing_access": {PrepareTx: noopPrepareTx},
		"missing_source": {CheckAccess: noopCheckAccess},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := local.Command("orders", "missing.yaml")
			if cmd.Prepare != nil || cmd.Assemble != nil {
				t.Fatalf("invalid local produced runnable command Prepare=%v Assemble=%v", cmd.Prepare != nil, cmd.Assemble != nil)
			}
			if err := cmd.Run(canceled, resenddelivery.Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Command.Run(canceled) = %v, want jobs.ErrRegistry", err)
			}
			if err := local.Run(canceled, &pgxpool.Pool{}, resenddelivery.Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Run(canceled) = %v, want jobs.ErrRegistry", err)
			}
			if _, err := local.PrepareRegistration(resenddelivery.Config{}, nil); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("PrepareRegistration = %v, want jobs.ErrRegistry", err)
			}
		})
	}
}

func TestLocalBeforeIntakeRunAndPrepareRegistration(t *testing.T) {
	validCfg := validTrackedConfig(t)
	checkCalls := 0
	local := resenddelivery.Local{
		CheckAccess: func(context.Context, *pgxpool.Pool) error {
			checkCalls++
			return jobs.ErrAccess
		},
		PrepareTx:    noopPrepareTx,
		BeforeIntake: func(context.Context, func(context.Context) bool) error { return nil },
	}
	cmd := local.Command("orders", "mail.yaml")
	if cmd.Prepare == nil || cmd.BeforeIntake == nil {
		t.Fatalf("valid command missing Prepare=%v or BeforeIntake=%v", cmd.Prepare != nil, cmd.BeforeIntake != nil)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	pool := &pgxpool.Pool{}
	if err := local.Run(canceled, pool, validCfg); !errors.Is(err, context.Canceled) || checkCalls != 0 {
		t.Fatalf("Run(canceled) = %v (checkCalls=%d), want context.Canceled", err, checkCalls)
	}

	err := local.Run(t.Context(), pool, resenddelivery.Config{})
	detail, ok := configerr.Details(err)
	if !errors.Is(err, jobs.ErrConfig) || !ok || detail.Field != "Source" || checkCalls != 0 {
		t.Fatalf("Run(empty config) = %v (detail=%+v, checkCalls=%d), want Source config error", err, detail, checkCalls)
	}

	if _, err := local.PrepareRegistration(validCfg, nil); !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("PrepareRegistration(nil scope) = %v, want proc.ErrRegistration", err)
	}

	if err := local.Run(t.Context(), pool, validCfg); !errors.Is(err, jobs.ErrAccess) || checkCalls != 1 {
		t.Fatalf("Run(valid config) = %v (checkCalls=%d), want jobs.ErrAccess and 1", err, checkCalls)
	}

	var reg jobs.Registration
	resources, err := proc.Assemble(func(scope *proc.Scope) error {
		var prepErr error
		reg, prepErr = local.PrepareRegistration(validCfg, scope)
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
		t.Fatalf("registered tracked worker invalid: %v", err)
	}
	r.SetStopBudget(time.Second, 2*time.Second)
	if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("expected drain reserve enforcement, got %v", err)
	}

	for _, tc := range []struct {
		name     string
		conflict func(*jobs.Registry)
	}{
		{"mail_queue", func(r *jobs.Registry) { jobs.DeclareKind[mailenqueue.Args](r, "other") }},
		{"webhook_queue", func(r *jobs.Registry) { jobs.DeclareKind[ingest.Args](r, "other") }},
	} {
		t.Run("registers/"+tc.name, func(t *testing.T) {
			dup := jobs.NewRegistry()
			if err := reg(dup, pool); err != nil {
				t.Fatal(err)
			}
			tc.conflict(dup)
			if err := dup.Validate(); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s binding conflict Validate() = %v, want jobs.ErrRegistry", tc.name, err)
			}
		})
	}
}
