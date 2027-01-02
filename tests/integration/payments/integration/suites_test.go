//go:build integration

package integration_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/payments/paymentrelay"
	"example.com/backend/internal/platform/payments/stripe/striperelay"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func dropOwner(t *testing.T, c *pgtest.Cluster, owner string) {
	t.Helper()
	ctx := t.Context()
	admin := connectAdmin(t, ctx, c.AdminDSN("postgres"))
	_, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{owner}.Sanitize()+" WITH (FORCE)")
	check(t, err)
	_, err = admin.Exec(ctx, fmt.Sprintf(`DO $$
DECLARE r record;
BEGIN
	FOR r IN SELECT rolname FROM pg_roles WHERE rolname LIKE '%s\_%%' ESCAPE '\' LOOP
		EXECUTE format('DROP ROLE IF EXISTS %%I', r.rolname);
	END LOOP;
END $$;`, owner))
	check(t, err)
}

func prepareOwner(t *testing.T, c *pgtest.Cluster, owner string, opts migrate.Options) migrate.Options {
	t.Helper()
	dropOwner(t, c, owner)
	c.Prepare(t, owner, strings.Join(opts.Roles, ","))
	opts.Config = c.Config(owner + "_migrator")
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
	return opts
}

func TestPaymentsLocal(t *testing.T) {
	cluster := pgtest.Start(t)
	t.Run("api_access", func(t *testing.T) { testPaymentsAPIAccess(t, cluster) })
	t.Run("receipt", func(t *testing.T) { testPaymentReceipt(t, cluster) })
	t.Run("late_dispatch", func(t *testing.T) { exerciseRental(t, cluster, false) })
	t.Run("settlement_mode", func(t *testing.T) { testPaymentsSettlementMode(t, cluster, false) })
}

func TestPaymentsEvents(t *testing.T) {
	cluster := pgtest.Start(t)
	t.Run("decision", func(t *testing.T) { testPaymentDecisions(t, cluster) })
	t.Run("payment", func(t *testing.T) { testPaymentsInquiryBeforeRetryAndIdempotency(t, cluster) })
	t.Run("periodic", func(t *testing.T) { testPeriodicMaintenanceAcrossPaymentLeaders(t, cluster) })
	t.Run("reconcile_processing", func(t *testing.T) { testProcessingSnoozesUntilReview(t, cluster) })
	t.Run("reconcile_main", func(t *testing.T) { testPaymentsReconciliation(t, cluster) })
	t.Run("late_dispatch", func(t *testing.T) { exerciseRental(t, cluster, true) })
	t.Run("settlement_mode", func(t *testing.T) { testPaymentsSettlementMode(t, cluster, true) })
	t.Run("relay_readiness", func(t *testing.T) { testPaymentsRelayReadiness(t, cluster) })
	t.Run("relay_lifecycle", func(t *testing.T) { testPaymentsRelayLifecycleAndRecovery(t, cluster) })
	t.Run("publish_bound", func(t *testing.T) {
		testPublishOnlyBoundPaymentFacts(t, cluster, "payments", paymentrelay.Runner(outcome.Publication()))
	})
}

func TestStripeLocal(t *testing.T) {
	cluster := pgtest.Start(t)
	t.Run("binding", func(t *testing.T) { testStripeBinding(t, cluster) })
	t.Run("key_config", func(t *testing.T) { testStripeWorkerKeyDiagnostics(t, cluster) })
	t.Run("webhook_ingress", func(t *testing.T) { testStripeWebhookIngress(t, cluster) })
	t.Run("webhook_redrive", func(t *testing.T) { testStripeRedrive(t, cluster) })
	t.Run("profile", func(t *testing.T) { testStripeProfile(t, cluster, false) })
	t.Run("release_direct", func(t *testing.T) { exerciseStripeRelease(t, cluster, false) })
}

func TestStripeEvents(t *testing.T) {
	cluster := pgtest.Start(t)
	t.Run("gap", func(t *testing.T) { testStripeGap(t, cluster) })
	t.Run("leaders", func(t *testing.T) { testStripeMaintenanceLeaders(t, cluster) })
	t.Run("notice_settlement", func(t *testing.T) { testStripeNoticeSettlement(t, cluster) })
	t.Run("profile", func(t *testing.T) { testStripeProfile(t, cluster, true) })
	t.Run("publish_bound", func(t *testing.T) {
		testPublishOnlyBoundPaymentFacts(t, cluster, "paystripe", striperelay.Runner(outcome.Publication()))
	})
	t.Run("release_lost_confirmation", func(t *testing.T) { exerciseStripeRelease(t, cluster, true) })
	t.Run("independent_restore", func(t *testing.T) { testStripeIndependentRestore(t, cluster) })
}
