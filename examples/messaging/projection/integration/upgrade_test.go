//go:build integration

package projection_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/projection"
	"example.com/backend/examples/messaging/projection/schema"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestUpgradeOrderedInbox(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "projection", "worker")
	old := fstest.MapFS{}
	entries, err := schema.MigrationsFS.ReadDir("migrations")
	check(t, err)
	for _, e := range entries {
		if e.Name() > "00004_inbox_revisions.sql" {
			continue
		}
		data, err := schema.MigrationsFS.ReadFile("migrations/" + e.Name())
		check(t, err)
		old[e.Name()] = &fstest.MapFile{Data: data}
	}
	_, err = migrate.Run(ctx, migrate.WithInboxVerification(migrate.Options{
		Owner: "projection", Roles: []string{"worker"}, Config: cluster.Config("projection_migrator"),
		Base: migrate.Input{FS: old}, River: jobsmigrate.Apply,
	}))
	check(t, err)
	cfg := cluster.Config("projection_worker")
	pool, h := worker(t, cfg)
	admin := connectAdmin(t, cluster)
	d := inbox.Delivery{Message: message(t, entity, 2, 2), LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	check(t, inbox.Process(ctx, pool, d, h))
	previous := inbox.Handle(func(m event.Message) (event.Identity, struct{}, error) {
		id, err := event.Parse(m)
		return id, struct{}{}, err
	}, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, struct{}) error { return nil })
	check(t, inbox.Process(ctx, pool, d, previous))
	if err := h.CheckOrderedAccess(ctx, pool); err == nil {
		t.Fatal("old journal accepted publication profile")
	}
	for _, want := range []string{"applied=2", "applied=0"} {
		out, err := cluster.Migration(t, "..", "projection").CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != want {
			t.Fatalf("upgrade expected %s, got %q %v", want, out, err)
		}
	}
	check(t, h.CheckOrderedAccess(ctx, pool))
	observer := pgtest.DiagnosticReader(t, admin, "ordered_inbox.sql")
	var blocked bool
	check(t, observer.QueryRow(ctx, `SELECT pending=1 AND ready=0 AND conflicts=0 AND waiting_for=1 AND oldest_age>=interval '0'
		FROM diagnostics.ordered_inbox`).Scan(&blocked))
	if !blocked {
		t.Fatal("missing predecessor not visible to operator")
	}
	first := d
	first.Message, first.Sequence = message(t, entity, 1, 1), 2
	check(t, inbox.Process(ctx, pool, first, h))
	r := reconciler(pool, h, logical)
	for _, want := range []bool{true, false} {
		got, err := r.Repair(ctx)
		if got != want || err != nil {
			t.Fatalf("repair legacy pending = %t %v, want %t", got, err, want)
		}
	}
	inspect(t, cluster, `SELECT (SELECT count(*)=1 FROM app.river_job)
		AND (SELECT revision=1 FROM app.projection)
		AND (SELECT status='conflict' FROM app.inbox_revisions WHERE revision=2)
		AND (SELECT resolution_state='investigating' FROM app.inbox_quarantine)`)
	_, err = admin.Exec(ctx, "REVOKE UPDATE(publication_binding) ON app.inbox_revisions FROM projection_worker")
	check(t, err)
	out, err := cluster.Migration(t, "..", "projection").CombinedOutput()
	if err == nil || strings.TrimSpace(string(out)) != `migration_postconditions check=SchemaVerifySQL[1] cause="expected true"` {
		t.Fatalf("missing view grant: %q, %v", out, err)
	}
	err = projection.Subscriber().Run(ctx, runner.Config{Postgres: cfg, LogicalConsumer: logical, Generation: "test", Durable: "PROJECTION_ORDERS"})
	if !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("missing grant before broker: %v", err)
	}
}
