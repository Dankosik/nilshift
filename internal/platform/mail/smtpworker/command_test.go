package smtpworker_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/smtp"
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
		name  string
		local smtpworker.Local
		cfg   smtpworker.Config
		want  error
	}{
		{"missing_access", smtpworker.Local{PrepareTx: local.PrepareTx}, smtpworker.Config{}, jobs.ErrRegistry},
		{"missing_source", smtpworker.Local{CheckAccess: local.CheckAccess}, smtpworker.Config{}, jobs.ErrRegistry},
		{"workers", local, smtpworker.Config{MaxWorkers: -1, SMTP: smtp.Config{Host: "relay.example.test", From: "sender@example.test"}}, jobs.ErrConfig},
		{"smtp", local, smtpworker.Config{}, smtp.ErrConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.local.Command("orders", "mail.yaml").Run(t.Context(), tc.cfg); !errors.Is(err, tc.want) {
				t.Fatalf("startup returned %v, want %v", err, tc.want)
			}
		})
	}
}
