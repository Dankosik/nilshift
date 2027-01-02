package maintenance_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/record"
	payenqueue "example.com/backend/internal/platform/payments/job"
	"example.com/backend/internal/platform/payments/stripe/maintenance"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestStripeRelayMaintenance(t *testing.T) {
	for _, tc := range []struct {
		name     string
		conflict func(*jobs.Registry)
		want     error
	}{
		{"compatible", nil, nil},
		{"wrong_settlement_queue", func(r *jobs.Registry) {
			jobs.DeclareKind[payenqueue.StripeArgs](r, payenqueue.Queue)
		}, jobs.ErrRegistry},
		{"wrong_webhook_queue", func(r *jobs.Registry) {
			jobs.DeclareKind[ingest.Args](r, payenqueue.StripeQueue)
		}, jobs.ErrRegistry},
		{"duplicate_reconciliation", func(r *jobs.Registry) {
			jobs.Periodic[payenqueue.ReconcileArgs](r, time.Minute)
		}, jobs.ErrRegistry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			jobs.RegisterWorker(r, 1, river.WorkFunc(func(context.Context, *river.Job[outbox.PublishEvent]) error {
				return errors.New("unexpected publication")
			}))
			if tc.conflict != nil {
				tc.conflict(r)
			}
			err := maintenance.DeclareJobsAndScheduleReconciliation(r).Validate()
			if !errors.Is(err, tc.want) {
				t.Fatalf("startup: %v, want %v", err, tc.want)
			}
		})
	}
}
