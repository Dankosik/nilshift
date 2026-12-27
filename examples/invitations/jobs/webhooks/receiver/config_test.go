package receiver_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/webhooks/receiver"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/resenddelivery"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/resendhook"
)

func TestRecipientKeyStartupDiagnostics(t *testing.T) {
	const (
		keyVersion = "private-key-version"
		field      = "Source.RecipientKeyFiles"
	)
	keyContent := strings.Repeat("recipient-key-canary-", 2)
	dir := t.TempDir()
	signingPath := filepath.Join(dir, "signing")
	signingSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte(keyContent))
	if err := os.WriteFile(signingPath, []byte(signingSecret), 0o600); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(t.Context(), "postgres://user:pass@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	for _, tc := range []struct {
		name       string
		content    string
		cause      error
		apiField   string
		apiReason  string
		workField  string
		workReason string
	}{
		{"unreadable", "", regfile.ErrRead, field, "unreadable", field, "unreadable"},
		{"invalid_file", keyContent + "\nextra", secretfile.ErrInvalid, field, "invalid", field, "invalid"},
		{"invalid_source", "short-secret", resendhook.ErrRecipients, "Source", "invalid", "Source", "invalid"},
		{"valid", keyContent, nil, "", "", "From", "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, "private-"+tc.name)
			if tc.content != "" {
				if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cfg := resendhook.Source{
				SourceID:          "resend:test:account:invitations",
				RecipientKeyFiles: map[string]string{keyVersion: path},
			}
			if recipients, err := cfg.Open(); !errors.Is(err, tc.cause) || (recipients == nil) != (tc.cause != nil) {
				t.Fatalf("Open returned %v, want cause %v", err, tc.cause)
			}

			api := receiver.Config{
				Source: cfg, SigningSecretFiles: []string{signingPath},
				TeamID: "7e09dc4e-7611-4bdb-8301-21980bcb6292", MaxBytes: 1024,
			}
			var checks bearerapi.Checks
			resources, apiErr := proc.Assemble(func(scope *proc.Scope) error {
				mount, err := receiver.Prepare(api, scope)
				if err != nil {
					return err
				}
				checks, err = mount(http.NewServeMux(), pool, api, scope)
				return err
			})
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
				defer cancel()
				if err := resources.Close(ctx); err != nil {
					t.Error(err)
				}
			})
			if tc.cause == nil {
				if apiErr != nil || checks.SignedPOST == nil {
					t.Fatalf("valid source did not mount: %v", apiErr)
				}
			} else {
				assertStartupIssue(t, apiErr, bearerapi.ErrConfig, configerr.Detail{
					Component: "api", Field: tc.apiField, Reason: tc.apiReason,
				}, path, keyVersion, keyContent, tc.content)
			}

			local := resenddelivery.Local{CheckAccess: prepare.CheckSourceAccess, PrepareTx: prepare.Prepare}
			workerErr := local.Run(t.Context(), pool, resenddelivery.Config{Source: cfg})
			want := configerr.Detail{Component: "worker", Field: tc.workField, Reason: tc.workReason}
			if tc.cause == nil {
				want.Component = "resend"
				if !errors.Is(workerErr, resend.ErrConfig) {
					t.Fatalf("valid source did not reach Resend config validation: %v", workerErr)
				}
			}
			assertStartupIssue(t, workerErr, jobs.ErrConfig, want, path, keyVersion, keyContent, tc.content)
		})
	}
}

func assertStartupIssue(t *testing.T, err, category error, want configerr.Detail, sensitive ...string) {
	t.Helper()
	detail, ok := configerr.Details(err)
	if !errors.Is(err, category) || !ok || detail != want {
		t.Errorf("error %v has detail %+v, want category %v with detail %+v", err, detail, category, want)
	}
	for _, value := range sensitive {
		if value != "" && strings.Contains(fmt.Sprintf("%v %+v %#v", err, err, err), value) {
			t.Error("startup error leaked recipient key configuration")
		}
	}
}
