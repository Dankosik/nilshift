package paymentschema_test

import (
	"slices"
	"testing"

	"example.com/backend/internal/platform/paymentschema"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestSettlementProfiles(t *testing.T) {
	for _, tc := range []struct {
		owner         string
		local, events migrate.Options
	}{
		{"payments", paymentschema.LocalMigrations(), paymentschema.EventsMigrations()},
		{"paystripe", paymentschema.StripeLocalMigrations(), paymentschema.StripeEventsMigrations()},
	} {
		for _, o := range []migrate.Options{tc.local, tc.events} {
			plan, err := o.Plan()
			roles := []string{"app", "worker"}
			if tc.owner == "paystripe" {
				roles = append(roles, "webhook")
			}
			if err != nil || o.Owner != tc.owner || !plan.River || !slices.Equal(plan.Roles, roles) {
				t.Fatalf("profile %s: plan=%v err=%v", tc.owner, plan, err)
			}
			events := slices.Contains(plan.Files, "00005_events.sql")
			stripe := tc.owner == "paystripe"
			if slices.Contains(plan.Files, "00008_stripe_intents.sql") != stripe ||
				slices.Contains(plan.Files, "00009_stripe_execution.sql") != stripe ||
				slices.Contains(plan.Files, "00014_webhook_role.sql") != stripe ||
				events == slices.Contains(plan.Files, "00004_local.sql") ||
				events != slices.Contains(plan.Files, "00012_publications.sql") ||
				events != slices.Contains(plan.Files, "00015_job_attempt_guard.sql") {
				t.Fatalf("incompatible migrations for %s: %v", tc.owner, plan.Files)
			}
		}
	}
}
