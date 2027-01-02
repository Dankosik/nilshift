package paymentrelay_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/paymentrelay"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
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

func TestRunnerForGuardsAndDelegation(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	noopPublish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, errors.New("unexpected publish")
	}
	validPub := payworker.Publication{
		Stream: "PAYMENTS",
		Verify: func(payworker.Outcome, outbox.Publication) error { return nil },
	}
	for _, tc := range []struct {
		name    string
		owner   string
		pub     payworker.Publication
		declare func(*jobs.Registry) *jobs.Registry
	}{
		{"empty_owner", "", validPub, payworker.DeclareJobsAndScheduleReconciliation},
		{"invalid_owner", "bad owner", validPub, payworker.DeclareJobsAndScheduleReconciliation},
		{"nil_declare", "custompay", validPub, nil},
		{"invalid_publication", "custompay", payworker.Publication{}, payworker.DeclareJobsAndScheduleReconciliation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setup := paymentrelay.RunnerFor(tc.owner, tc.pub, tc.declare)
			if setup.Verify != nil || !errors.Is(setup.Registry(pool, noopPublish).Validate(), jobs.ErrRegistry) {
				t.Fatalf("RunnerFor(%s) produced a valid relay registry", tc.name)
			}
			if tc.owner == "" || tc.owner == "bad owner" || tc.declare == nil {
				if err := setup.Command("").Run(t.Context(), relay.Config{}); !errors.Is(err, jobs.ErrRegistry) {
					t.Fatalf("RunnerFor(%s) Command.Run = %v, want ErrRegistry", tc.name, err)
				}
			}
		})
	}

	declared := 0
	setup := paymentrelay.RunnerFor("custompay", validPub, func(r *jobs.Registry) *jobs.Registry {
		declared++
		return payworker.DeclareJobsAndScheduleReconciliation(r)
	})
	if setup.Owner != "custompay" || setup.ServiceName != "custompay-relay" ||
		setup.CheckAccess == nil || setup.Verify == nil || setup.MaxWorkers != 1 {
		t.Fatalf("unexpected custom relay setup: owner=%q service=%q workers=%d", setup.Owner, setup.ServiceName, setup.MaxWorkers)
	}
	if err := setup.Registry(pool, noopPublish).Validate(); err != nil || declared != 1 {
		t.Fatalf("custom relay Registry.Validate() = %v (declared=%d), want nil and 1", err, declared)
	}
}
