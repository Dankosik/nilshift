package paymentschema_test

import (
	"slices"
	"testing"

	"example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestSettlementProfiles(t *testing.T) {
	for _, tc := range []struct {
		owner, mode string
		opts        migrate.Options
	}{
		{"payments", "local", paymentschema.LocalMigrations()},
		{"payments", "events", paymentschema.EventsMigrations()},
		{"paystripe", "local", paymentschema.StripeLocalMigrations()},
		{"paystripe", "events", paymentschema.StripeEventsMigrations()},
	} {
		t.Run(tc.owner+"/"+tc.mode, func(t *testing.T) {
			stripe := tc.owner == "paystripe"
			roles := []string{"app", "worker"}
			if stripe {
				roles = append(roles, "webhook")
			}
			plan, err := tc.opts.Plan()
			if err != nil || plan.Owner != tc.owner || !plan.River || !slices.Equal(plan.Roles, roles) {
				t.Fatalf("plan=%v err=%v", plan, err)
			}
			for file, want := range map[string]bool{
				"00004_local.sql":             tc.mode == "local",
				"00005_events.sql":            tc.mode == "events",
				"00008_stripe_intents.sql":    stripe,
				"00009_stripe_execution.sql":  stripe,
				"00012_publications.sql":      tc.mode == "events",
				"00014_webhook_role.sql":      stripe,
				"00015_job_attempt_guard.sql": tc.mode == "events",
			} {
				if slices.Contains(plan.Files, file) != want {
					t.Errorf("want %s present=%t in %v", file, want, plan.Files)
				}
			}
			for check, want := range map[string]bool{
				"app.payment_publications.worker_privileges": tc.mode == "events",
				"app.stripe_intents.worker_privileges":       stripe,
				"app.stripe_dispatch.worker_privileges":      stripe,
				"stripe":                                     stripe,
			} {
				if slices.Contains(plan.Checks, check) != want {
					t.Errorf("want check %s present=%t in %v", check, want, plan.Checks)
				}
			}
		})
	}
}
