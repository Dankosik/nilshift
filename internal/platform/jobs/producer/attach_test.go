package producer_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestAttachAndAttachWithAccess(t *testing.T) {
	pool := postgrestest.UnreachablePool(t)
	logs := oteltest.CaptureLogs(t)

	if client, err := producer.Attach(nil, pool); client != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("nil scope: client=%v err=%v", client, err)
	}
	var sealed *proc.Scope
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		sealed = life
		if client, err := producer.Attach(life, nil); client != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("nil pool: client=%v err=%v", client, err)
		}
		if client, err := producer.AttachWithAccess(life, postgres.Observer{Pool: pool, Message: "custom"}, "", ""); client != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("empty phase: client=%v err=%v", client, err)
		}
		if client, err := producer.Attach(life, pool); err != nil || client == nil {
			t.Fatalf("Attach: client=%v err=%v", client, err)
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
	if out := logs.String(); !strings.Contains(out, `"msg":"job producer"`) || !strings.Contains(out, `"phase":"enqueue"`) {
		t.Fatalf("missing producer access diagnostic: %s", out)
	}
	if client, err := producer.Attach(sealed, pool); client != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("sealed scope: client=%v err=%v", client, err)
	}

	logs.Reset()
	custom, err := proc.Assemble(func(life *proc.Scope) error {
		client, err := producer.AttachWithAccess(
			life,
			postgres.Observer{Pool: pool, Message: "catalog producer"},
			"catalog_enqueue",
			"has_table_privilege('app.catalog', 'INSERT')",
		)
		if err != nil || client == nil {
			t.Fatalf("AttachWithAccess: client=%v err=%v", client, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		if err := custom.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if custom.CheckAccess(t.Context()) == nil {
		t.Fatal("unreachable custom producer passed readiness")
	}
	if out := logs.String(); !strings.Contains(out, `"msg":"catalog producer"`) || !strings.Contains(out, `"phase":"catalog_enqueue"`) {
		t.Fatalf("missing custom producer access diagnostic: %s", out)
	}
}
