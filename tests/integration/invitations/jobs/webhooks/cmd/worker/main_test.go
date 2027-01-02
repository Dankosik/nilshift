package main

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/tests/integration/invitations/jobs/prepare"
)

func TestTrackedWorkerRequiresSourceBeforeOpeningPool(t *testing.T) {
	cmd := resenddelivery.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Command("invitations", "")
	err := cmd.Run(t.Context(), resenddelivery.Config{})
	detail, ok := configerr.Details(err)
	if !errors.Is(err, jobs.ErrConfig) || !ok || detail.Field != "Source" {
		t.Fatalf("expected a source configuration error, got %v", err)
	}
}
