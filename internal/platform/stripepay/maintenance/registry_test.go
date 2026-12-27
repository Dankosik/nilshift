package maintenance_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/stripepay/maintenance"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestStripeRelayMaintenance(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	for _, tc := range []struct {
		name     string
		conflict func(*jobs.Registry)
		want     error
	}{
		{"compatible", nil, jobs.ErrStartup},
		{"wrong_settlement_queue", func(r *jobs.Registry) {
			jobs.DeclareKind[payenqueue.StripeArgs](r, payenqueue.Queue)
		}, jobs.ErrRegistry},
		{"wrong_webhook_queue", func(r *jobs.Registry) {
			jobs.DeclareKind[ingest.Args](r, payenqueue.StripeQueue)
		}, jobs.ErrRegistry},
		{"duplicate_reconciliation", func(r *jobs.Registry) {
			jobs.DeclareKind[payenqueue.ReconcileArgs](r, payenqueue.Queue)
			jobs.RegisterPeriodic[payenqueue.ReconcileArgs](r, payenqueue.Queue, time.Minute)
		}, jobs.ErrRegistry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := jobs.NewRegistry()
			jobs.Register(r, outbox.Queue, 1, river.WorkFunc(func(context.Context, *river.Job[outbox.PublishEventV1]) error {
				return errors.New("unexpected publication")
			}))
			if tc.conflict != nil {
				tc.conflict(r)
			}
			err := jobs.Run(t.Context(), pool, maintenance.DeclareJobsAndScheduleReconciliation(r))
			if !errors.Is(err, tc.want) {
				t.Fatalf("startup: %v, want %v", err, tc.want)
			}
		})
	}
}
