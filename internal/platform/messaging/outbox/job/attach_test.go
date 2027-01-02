package outboxjob_test

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/job"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
)

func TestAttachRequiresValidContractAndQueueAccess(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
	type route = outbox.Route[*wrapperspb.Int64Value]
	move := route{Stream: "MOVES", Contract: event.Proto("shipments.move", func(_ event.Occurrence, p *wrapperspb.Int64Value) bool { return p.GetValue() > 0 })}
	var sealed *proc.Scope
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		sealed = scope
		if publish, err := outboxjob.Attach(scope, nil, move); err == nil || publish != nil {
			t.Fatal("accepted missing pool")
		}
		if publish, err := outboxjob.Attach(scope, pool, route{Stream: "MOVES"}); err == nil || publish != nil {
			t.Fatal("accepted missing binding")
		}
		if publish, err := outboxjob.Attach(scope, pool, route{Contract: move.Contract, Stream: "bad.stream"}); err == nil || publish != nil {
			t.Fatal("accepted invalid stream")
		}
		_, err := outboxjob.Attach(scope, pool, move)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if life.CheckAccess(t.Context()) == nil {
		t.Fatal("producer ready without its queue")
	}
	if publish, err := outboxjob.Attach(sealed, pool, move); !errors.Is(err, proc.ErrRegistration) || publish != nil {
		t.Fatal("registration after assembly returned a publisher")
	}
}
