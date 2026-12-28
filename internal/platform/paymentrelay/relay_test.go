package paymentrelay_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentrelay"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
)

func TestRunnerRejectsInvalidPublication(t *testing.T) {
	t.Parallel()
	pool := postgrestest.ClosedPool(t)
	noopPublish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, errors.New("unexpected publish")
	}
	for _, pub := range []payworker.Publication{
		{},
		{Stream: "PAYMENTS"},
		{Stream: "PAYMENTS.*", Verify: func(payworker.Outcome, outbox.Publication) error { return nil }},
		{Verify: func(payworker.Outcome, outbox.Publication) error { return nil }},
	} {
		setup := paymentrelay.Runner(pub)
		if setup.Verify != nil {
			t.Fatalf("invalid publication %+v produced non-nil verifier", pub)
		}
		_, err := proc.Assemble(func(life *proc.Scope) error {
			reg, err := setup.Command("").Assemble(t.Context(), pool, relay.Config{}, life)
			if reg != nil {
				t.Fatalf("invalid publication %+v returned non-nil registry", pub)
			}
			return err
		})
		if !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("invalid publication %+v assembled err=%v, want ErrRegistry", pub, err)
		}
		if err := jobs.Run(t.Context(), pool, setup.Registry(pool, noopPublish)); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("invalid publication %+v Registry jobs.Run=%v, want ErrRegistry", pub, err)
		}
	}
}

func TestRunnerWiresPaymentRelayAndMaintenance(t *testing.T) {
	t.Parallel()
	pool := postgrestest.ClosedPool(t)
	setup := paymentrelay.Runner(payworker.Publication{
		Stream: "PAYMENTS",
		Verify: func(payworker.Outcome, outbox.Publication) error { return nil },
	})
	if setup.Owner != paymentstate.Owner || setup.ServiceName != paymentstate.Owner+"-relay" {
		t.Fatalf("unexpected identity owner=%q service=%q", setup.Owner, setup.ServiceName)
	}
	if setup.CheckAccess == nil || setup.Verify == nil || setup.MaxWorkers != 1 || setup.Configure == nil {
		t.Fatal("valid publication produced incomplete relay setup")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := setup.CheckAccess(canceled, pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled", err)
	}
	if err := setup.Verify(t.Context(), pool, outbox.Publication{Stream: "OTHER", ID: "019b9523-d718-7871-9e50-8abedb47bcb7"}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("Verify(wrong stream) = %v, want outbox.ErrInvalid", err)
	}

	cmd := setup.Command("")
	var reg *jobs.Registry
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var assembleErr error
		reg, assembleErr = cmd.Assemble(t.Context(), pool, relay.Config{}, life)
		return assembleErr
	})
	if err != nil || reg == nil || reg.Connect == nil || reg.Ready == nil {
		t.Fatalf("Assemble returned reg=%v err=%v", reg, err)
	}
	if err := resources.Close(t.Context()); err != nil {
		t.Fatalf("Close resources returned %v", err)
	}

	for _, tc := range []struct {
		name     string
		ctx      context.Context
		conflict func(*jobs.Registry)
		want     error
	}{
		{"compatible", canceled, nil, context.Canceled},
		{"wrong_payment_queue", t.Context(), func(r *jobs.Registry) {
			jobs.DeclareKind[payenqueue.Args](r, outbox.Queue)
		}, jobs.ErrRegistry},
		{"duplicate_reconciliation", t.Context(), func(r *jobs.Registry) {
			jobs.Periodic[payenqueue.ReconcileArgs](r, time.Minute)
		}, jobs.ErrRegistry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := setup.Registry(pool, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
				return nil, errors.New("unexpected publish")
			})
			if tc.conflict != nil {
				tc.conflict(r)
			}
			if err := jobs.Run(tc.ctx, pool, r); !errors.Is(err, tc.want) {
				t.Fatalf("jobs.Run = %v, want %v", err, tc.want)
			}
		})
	}
}
