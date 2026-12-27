package resenddelivery_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/resenddelivery"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/resendhook"
)

func TestLookupNeedsSeparateCredentialsBeforeDatabaseAccess(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	dir := t.TempDir()
	put := func(name, value string) string {
		path := dir + "/" + name
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cfg := resenddelivery.Config{Source: resendhook.Source{SourceID: "rentals:test", RecipientKeyFiles: map[string]string{"active": put("recipient", strings.Repeat("x", 32))}}}
	cfg.Mail.From = "desk@example.test"
	cfg.Mail.APIKeyFile = put("send", "send-only")
	checkAccess := errors.New("source reached")
	local := resenddelivery.Local{
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return checkAccess },
		PrepareTx: func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("closed"), nil
		},
	}
	for _, path := range []string{"", cfg.Mail.APIKeyFile} {
		cfg.LookupAPIKeyFile = path
		err := local.Run(t.Context(), pool, cfg)
		if detail, ok := configerr.Details(err); !ok || detail.Field != "LookupAPIKeyFile" {
			t.Fatalf("unsafe lookup config reached startup: %v", err)
		}
	}
	cfg.LookupAPIKeyFile = put("lookup", "lookup-only")
	if err := local.Run(t.Context(), pool, cfg); !errors.Is(err, checkAccess) {
		t.Fatalf("separate lookup credential rejected: %v", err)
	}
	cfg.LookupCAFile = dir + "/missing-ca"
	err = local.Run(t.Context(), pool, cfg)
	if detail, ok := configerr.Details(err); !ok || detail.Field != "LookupCAFile" || detail.Reason != string(configerr.Conflict) {
		t.Fatalf("lookup CA override without a URL: %v", err)
	}
	cfg.LookupCAFile = ""
	for _, tc := range []struct {
		field     string
		reason    configerr.Reason
		original  error
		canary    string
		configure func(*resenddelivery.Config)
	}{
		{"LookupAPIKeyFile", configerr.Unreadable, resend.ErrConfig.Field("APIKeyFile", configerr.Unreadable), dir + "/missing-lookup-key", func(c *resenddelivery.Config) {
			c.LookupAPIKeyFile = dir + "/missing-lookup-key"
		}},
		{"LookupBaseURL", configerr.Invalid, resend.ErrConfig.Field("BaseURL", configerr.Invalid), "lookup-private-token", func(c *resenddelivery.Config) {
			c.LookupBaseURL = "https://lookup.example.test?token=lookup-private-token"
		}},
		{"LookupCAFile", configerr.Unreadable, resend.ErrConfig.Field("CAFile", configerr.Unreadable), dir + "/missing-ca", func(c *resenddelivery.Config) {
			c.LookupBaseURL = "https://lookup.example.test"
			c.LookupCAFile = dir + "/missing-ca"
		}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			bad := cfg
			tc.configure(&bad)
			err := local.Run(t.Context(), pool, bad)
			want := configerr.Detail{Component: "resend", Field: tc.field, Reason: string(tc.reason)}
			if got, ok := configerr.Details(err); !ok || got != want || !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("startup = %v, want %s", err, want.String())
			}
			if !errors.Is(err, tc.original) {
				t.Fatal("original sender client error is missing")
			}
			if diagnostic, ok := configerr.Diagnostic(err); !ok || diagnostic != want.String() || strings.Contains(fmt.Sprintf("%v %#v", err, err), tc.canary) {
				t.Fatal("startup diagnostic did not expose only the safe lookup detail")
			}
		})
	}
}
