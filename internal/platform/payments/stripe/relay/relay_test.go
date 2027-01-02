package striperelay_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/record"
	payenqueue "example.com/backend/internal/platform/payments/job"
	"example.com/backend/internal/platform/payments/state"
	"example.com/backend/internal/platform/payments/stripe/relay"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestRunnerWiresStripeRelayAndMaintenance(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	noopPublish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, errors.New("unexpected publish")
	}
	invalid := striperelay.Runner(payworker.Publication{})
	if invalid.Verify != nil || !errors.Is(invalid.Registry(pool, noopPublish).Validate(), jobs.ErrRegistry) {
		t.Fatal("invalid publication produced a usable relay setup")
	}

	setup := striperelay.Runner(payworker.Publication{
		Stream: "RENTALS",
		Verify: func(payworker.Outcome, outbox.Publication) error { return nil },
	})
	if setup.Owner != paymentstate.StripeOwner || setup.ServiceName != paymentstate.StripeOwner+"-relay" ||
		setup.CheckAccess == nil || setup.Verify == nil || setup.MaxWorkers != 1 {
		t.Fatalf("unexpected relay setup: owner=%q service=%q workers=%d", setup.Owner, setup.ServiceName, setup.MaxWorkers)
	}
	if err := setup.Registry(pool, noopPublish).Validate(); err != nil {
		t.Fatalf("valid relay registry rejected: %v", err)
	}

	for _, tc := range []struct {
		name     string
		conflict func(*jobs.Registry)
	}{
		{"wrong_stripe_queue", func(r *jobs.Registry) { jobs.DeclareKind[payenqueue.StripeArgs](r, payenqueue.Queue) }},
		{"wrong_webhook_queue", func(r *jobs.Registry) { jobs.DeclareKind[ingest.Args](r, payenqueue.StripeQueue) }},
		{"duplicate_reconciliation", func(r *jobs.Registry) {
			jobs.DeclareKind[payenqueue.ReconcileArgs](r, payenqueue.Queue)
			jobs.RegisterPeriodic[payenqueue.ReconcileArgs](r, payenqueue.Queue, time.Minute)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := setup.Registry(pool, noopPublish)
			tc.conflict(r)
			if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Validate = %v, want ErrRegistry", err)
			}
		})
	}
}
