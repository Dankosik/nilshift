package maintenance_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/stripepay/maintenance"
)

func TestStripeRelayRequiresApprovalForEveryRetainedKind(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	for _, tc := range []struct {
		name  string
		kinds []string
		want  error
	}{
		{"complete", []string{"publish_event_v1", "stripe_settle_v1", "payment_reconcile_v1", "webhook_v1"}, jobs.ErrStartup},
		{"missing_webhook", []string{"publish_event_v1", "stripe_settle_v1", "payment_reconcile_v1"}, jobs.ErrRegistry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := jobs.NewRegistry()
			jobs.Register(registry, outbox.Queue, 1, river.WorkFunc(func(context.Context, *river.Job[outbox.PublishEventV1]) error {
				return errors.New("unexpected publication")
			}))
			registry.EnableSchemaWideCompletedCleanup(time.Hour, tc.kinds...)
			err := jobs.Run(t.Context(), pool, maintenance.DeclareJobsAndScheduleReconciliation(registry))
			if !errors.Is(err, tc.want) {
				t.Fatalf("startup: %v, want %v", err, tc.want)
			}
		})
	}
}
