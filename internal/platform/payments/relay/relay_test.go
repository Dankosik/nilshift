package paymentrelay_test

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
	"example.com/backend/internal/platform/payments/relay"
	"example.com/backend/internal/platform/payments/state"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestRunnerWiresPaymentRelayAndMaintenance(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	noopPublish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, errors.New("unexpected publish")
	}
	invalid := paymentrelay.Runner(payworker.Publication{})
	if invalid.Verify != nil || !errors.Is(invalid.Registry(pool, noopPublish).Validate(), jobs.ErrRegistry) {
		t.Fatal("invalid publication produced a usable relay setup")
	}

	setup := paymentrelay.Runner(payworker.Publication{
		Stream: "PAYMENTS",
		Verify: func(payworker.Outcome, outbox.Publication) error { return nil },
	})
	if setup.Owner != paymentstate.Owner || setup.ServiceName != paymentstate.Owner+"-relay" ||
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
		{"wrong_payment_queue", func(r *jobs.Registry) { jobs.DeclareKind[payenqueue.Args](r, outbox.Queue) }},
		{"duplicate_reconciliation", func(r *jobs.Registry) { jobs.Periodic[payenqueue.ReconcileArgs](r, time.Minute) }},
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
