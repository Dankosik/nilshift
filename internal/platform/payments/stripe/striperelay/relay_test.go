package striperelay_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/striperelay"
)

func TestRunnerWiresStripeRelayAndMaintenance(t *testing.T) {
	pool := &pgxpool.Pool{}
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

	r := setup.Registry(pool, noopPublish)
	jobs.DeclareKind[payenqueue.StripeArgs](r, payenqueue.Queue)
	if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("Validate with conflicting stripe queue = %v, want ErrRegistry", err)
	}
}
