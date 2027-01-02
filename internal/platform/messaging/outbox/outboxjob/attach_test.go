package outboxjob_test

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/messaging/outbox/outboxjob"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
)

func TestAttachRequiresValidContractAndQueueAccess(t *testing.T) {
	t.Parallel()
	pool := postgrestest.UnreachablePool(t)
	type route = outbox.Route[*wrapperspb.Int64Value]
	move := route{
		Stream: "MOVES",
		Contract: event.Proto("shipments.move", func(_ event.Occurrence, p *wrapperspb.Int64Value) bool {
			return p.GetValue() > 0
		}),
	}
	if publish, err := outboxjob.Attach(nil, pool, move); !errors.Is(err, proc.ErrRegistration) || publish != nil {
		t.Fatalf("nil scope = (nonNil=%t, %v), want ErrRegistration", publish != nil, err)
	}
	var sealed *proc.Scope
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		sealed = scope
		if publish, err := outboxjob.Attach(scope, nil, move); !errors.Is(err, proc.ErrRegistration) || publish != nil {
			t.Fatalf("nil pool = (nonNil=%t, %v), want ErrRegistration", publish != nil, err)
		}
		if publish, err := outboxjob.Attach(scope, pool, route{Stream: "MOVES"}); !errors.Is(err, outbox.ErrInvalid) || publish != nil {
			t.Fatalf("missing contract = (nonNil=%t, %v), want outbox.ErrInvalid", publish != nil, err)
		}
		if publish, err := outboxjob.Attach(scope, pool, route{Contract: move.Contract, Stream: "bad.stream"}); !errors.Is(err, outbox.ErrInvalid) || publish != nil {
			t.Fatalf("invalid stream = (nonNil=%t, %v), want outbox.ErrInvalid", publish != nil, err)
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
		t.Fatalf("registration after assembly = (nonNil=%t, %v), want ErrRegistration", publish != nil, err)
	}
}
