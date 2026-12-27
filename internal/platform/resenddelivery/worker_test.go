package resenddelivery_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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
	cfg.LookupBaseURL = "https://lookup.example.test"
	err = local.Run(t.Context(), pool, cfg)
	if detail, ok := configerr.Details(err); !ok || detail.Field != "CAFile" {
		t.Fatalf("lookup CA file was not checked: %v", err)
	}
}
