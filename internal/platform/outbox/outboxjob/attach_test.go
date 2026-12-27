package outboxjob_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/outboxjob"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
)

func TestAttachRequiresValidContractAndQueueAccess(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
	move := event.Binding{Subject: "shipments.move", Type: "move", Source: "urn:dispatch", Schema: "urn:dispatch:move"}
	var sealed *proc.Scope
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		sealed = scope
		if publish, err := outboxjob.Attach(scope, nil, move, "MOVES"); err == nil || publish != nil {
			t.Fatal("accepted missing pool")
		}
		if publish, err := outboxjob.Attach(scope, pool, event.Binding{}, "MOVES"); err == nil || publish != nil {
			t.Fatal("accepted missing binding")
		}
		if publish, err := outboxjob.Attach(scope, pool, move, "bad.stream"); err == nil || publish != nil {
			t.Fatal("accepted invalid stream")
		}
		_, err := outboxjob.Attach(scope, pool, move, "MOVES")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if life.CheckAccess(t.Context()) == nil {
		t.Fatal("producer ready without its queue")
	}
	if publish, err := outboxjob.Attach(sealed, pool, move, "MOVES"); !errors.Is(err, proc.ErrRegistration) || publish != nil {
		t.Fatal("registration after assembly returned a publisher")
	}
}
