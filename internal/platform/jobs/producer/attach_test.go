package producer_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
)

func TestAttachRequiresScopePoolAndQueueAccess(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(service.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

	if client, err := producer.Attach(nil, pool); client != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("nil scope: client=%v err=%v", client, err)
	}
	var sealed *proc.Scope
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		sealed = life
		if client, err := producer.Attach(life, nil); client != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("nil pool: client=%v err=%v", client, err)
		}
		if client, err := producer.AttachWithAccess(life, postgres.Observer{Pool: pool, Message: "custom producer"}, "", ""); client != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("empty phase: client=%v err=%v", client, err)
		}
		client, err := producer.Attach(life, pool)
		if err != nil || client == nil {
			t.Fatalf("attach: client=%v err=%v", client, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		if err := resources.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if resources.CheckAccess(t.Context()) == nil {
		t.Fatal("unreachable producer passed readiness")
	}
	out := logs.String()
	if !strings.Contains(out, `"msg":"job producer"`) || !strings.Contains(out, `"phase":"enqueue"`) {
		t.Fatalf("missing producer access diagnostic: %s", out)
	}
	if client, err := producer.Attach(sealed, pool); client != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("sealed scope: client=%v err=%v", client, err)
	}
}

func TestAttachWithAccessRegistersCustomCheck(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(service.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

	resources, err := proc.Assemble(func(life *proc.Scope) error {
		client, err := producer.AttachWithAccess(
			life,
			postgres.Observer{Pool: pool, Message: "catalog producer"},
			"catalog_enqueue",
			"has_table_privilege('app.catalog', 'INSERT')",
		)
		if err != nil || client == nil {
			t.Fatalf("attach with access: client=%v err=%v", client, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		if err := resources.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if resources.CheckAccess(t.Context()) == nil {
		t.Fatal("unreachable custom producer passed readiness")
	}
	out := logs.String()
	if !strings.Contains(out, `"msg":"catalog producer"`) || !strings.Contains(out, `"phase":"catalog_enqueue"`) {
		t.Fatalf("missing custom producer access diagnostic: %s", out)
	}
}
