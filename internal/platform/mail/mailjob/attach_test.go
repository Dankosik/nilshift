package mailjob_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailjob"
	"example.com/backend/internal/platform/proc"
)

func TestAttachRequiresScopePoolAndSpec(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/mail")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	spec := func(id string, _ time.Time) mailenqueue.Spec {
		return mailenqueue.Spec{SourceID: id}
	}
	if enqueue, err := mailjob.Attach(nil, pool, spec); enqueue != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("nil scope = (%v, %v), want ErrRegistration", enqueue != nil, err)
	}
	var sealed *proc.Scope
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		sealed = life
		if enqueue, err := mailjob.Attach(life, nil, spec); enqueue != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("missing pool = (%v, %v), want ErrRegistration", enqueue != nil, err)
		}
		if enqueue, err := mailjob.Attach[string](life, pool, nil); enqueue != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("missing spec = (%v, %v), want ErrRegistration", enqueue != nil, err)
		}
		enqueue, err := mailjob.Attach(life, pool, spec)
		if err != nil || enqueue == nil {
			t.Fatalf("attach: %v", err)
		}
		return nil
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		if err := resources.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if resources.CheckAccess(t.Context()) == nil {
		t.Fatal("unreachable producer did not prevent readiness")
	}
	if enqueue, err := mailjob.Attach(sealed, pool, spec); enqueue != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatal("producer escaped without registration")
	}
}
