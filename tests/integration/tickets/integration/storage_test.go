//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets"
	"example.com/backend/tests/integration/tickets/internal/export"
)

func TestTickets(t *testing.T) {
	db := pgtest.Start(t)
	db.Provision(t, "..")
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	resetRuns := func(t *testing.T) {
		t.Helper()
		_, err := admin.Exec(t.Context(), `TRUNCATE app.request_receipt, app.export_runs, app.river_job`)
		tickettest.Check(t, err)
	}
	resetAll := func(t *testing.T) {
		t.Helper()
		_, err := admin.Exec(t.Context(), `TRUNCATE app.request_receipt, app.export_runs, app.river_job, app.river_leader, app.river_queue, app.tickets, app.ticket_members, app.ticket_users RESTART IDENTITY CASCADE`)
		tickettest.Check(t, err)
		tickettest.SeedExports(t, admin)
	}
	t.Run("migrations", func(t *testing.T) {
		testTicketMigrations(t, db, admin)
	})
	t.Run("command_checks", func(t *testing.T) {
		testTicketCommandChecks(t, db)
	})
	tickettest.SeedExports(t, admin)
	t.Run("storage_and_roles", func(t *testing.T) {
		testTicketStorage(t, db)
		resetRuns(t)
	})
	t.Run("start", func(t *testing.T) {
		testStartExport(t, db)
		resetRuns(t)
	})
	t.Run("api", func(t *testing.T) {
		testTicketExportAPI(t, db)
		resetAll(t)
	})
	t.Run("rollout", func(t *testing.T) {
		testTicketExportRollout(t, db)
		resetAll(t)
	})
	t.Run("publish", func(t *testing.T) {
		testExportPublication(t, db)
		resetAll(t)
	})
	t.Run("reconcile", func(t *testing.T) {
		testTicketReconciliation(t, db)
	})
	t.Run("assignment_upgrade", func(t *testing.T) {
		tickettest.Check(t, admin.Close(t.Context()))
		testAssignmentUpgrade(t, db)
	})
}

func testTicketMigrations(t *testing.T, db *pgtest.Cluster, admin *pgx.Conn) {
	t.Helper()
	var empty bool
	if err := admin.QueryRow(t.Context(), `
		SELECT NOT EXISTS (TABLE app.ticket_users)
		    AND NOT EXISTS (TABLE app.tickets)
		    AND NOT EXISTS (TABLE app.export_runs)`).Scan(&empty); err != nil || !empty {
		t.Fatalf("unexpected bootstrap data: %v", err)
	}
	out, err := db.Migration(t, "..", "tickets").CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte("applied=0")) {
		t.Fatalf("repeat migration: %s (%v)", out, err)
	}
	opts := tickets.Migrations()
	opts.Config = db.Config("tickets_migrator")
	for i, drift := range []struct{ change, restore string }{
		{"ALTER TABLE app.river_job SET UNLOGGED", "ALTER TABLE app.river_job SET LOGGED"},
		{"ALTER TABLE app.export_runs SET UNLOGGED", "ALTER TABLE app.export_runs SET LOGGED"},
		{"GRANT SELECT ON app.export_runs TO PUBLIC", "REVOKE SELECT ON app.export_runs FROM PUBLIC"},
		{"GRANT UPDATE(response) ON app.request_receipt TO tickets_app", "REVOKE UPDATE(response) ON app.request_receipt FROM tickets_app"},
		{
			"ALTER TABLE app.export_runs ALTER COLUMN status DROP NOT NULL, ADD CONSTRAINT required_status NOT NULL status NOT VALID",
			"ALTER TABLE app.export_runs VALIDATE CONSTRAINT required_status",
		},
		{
			"GRANT DELETE ON app.river_job TO tickets_worker",
			"REVOKE DELETE ON app.river_job FROM tickets_worker",
		},
		{
			"ALTER TABLE app.export_runs ALTER COLUMN input DROP NOT NULL",
			"ALTER TABLE app.export_runs ALTER COLUMN input SET NOT NULL",
		},
		{
			"GRANT UPDATE (user_id) ON app.export_runs TO tickets_worker",
			"REVOKE UPDATE (user_id) ON app.export_runs FROM tickets_worker",
		},
		{
			"GRANT SELECT ON app.tickets TO tickets_worker",
			"REVOKE SELECT ON app.tickets FROM tickets_worker; GRANT SELECT(tenant_id,ticket_id,status,title) ON app.tickets TO tickets_worker",
		},
		{
			"GRANT INSERT ON app.ticket_assignment_change TO tickets_app",
			"REVOKE INSERT ON app.ticket_assignment_change FROM tickets_app",
		},
		{
			"REVOKE UPDATE (lock_anchor) ON app.ticket_members FROM tickets_worker",
			"GRANT UPDATE (lock_anchor) ON app.ticket_members TO tickets_worker",
		},
	} {
		_, err = admin.Exec(t.Context(), drift.change)
		tickettest.Check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			defer cancel()
			_, _ = admin.Exec(cleanCtx, drift.restore)
		})
		if i == 0 {
			out, err = db.Migration(t, "..", "tickets").CombinedOutput()
			if err == nil || !bytes.Contains(out, []byte("migration_postconditions")) {
				t.Fatalf("expected refusal after %s: %s (%v)", drift.change, out, err)
			}
		} else if n, err := migrate.Run(t.Context(), opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("expected refusal after %s: applied=%d err=%v", drift.change, n, err)
		}
		_, err = admin.Exec(t.Context(), drift.restore)
		tickettest.Check(t, err)
		if applied, err := migrate.Run(t.Context(), opts); err != nil || applied != 0 {
			t.Fatalf("after restoring access: applied=%d err=%v", applied, err)
		}
	}
}

func testTicketStorage(t *testing.T, db *pgtest.Cluster) {
	t.Helper()
	ctx := t.Context()
	app := tickettest.Connect(t, db.DSN("tickets_app"))
	worker := tickettest.Connect(t, db.DSN("tickets_worker"))
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	const id = "019a0000-0000-7000-8000-000000000301"
	args := exportjob.GenerateArgs{ExportID: id}
	var jobID int64
	tickettest.Check(t, app.QueryRow(ctx, `
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,$2,$3,3) RETURNING id`, args.Kind(), export.Queue, args).Scan(&jobID))
	const insert = `
		INSERT INTO app.export_runs
		    (export_id,tenant_id,user_id,intent_version,input,river_job_id)
		VALUES ($1,$2,$3,2,'{"filter":{"format":"csv","filters":{"status":"closed"}},"lifetime_us":86400000000,
		"request":{"operation":"tickets.export.start","key":"019a0000-0000-7000-8000-000000000001"}}',$4)`
	expectStorageError(t, worker, "42501", insert, id, tickettest.TenantID, tickettest.UserID, jobID)
	expectStorageError(t, app, "23503", insert, id, tickettest.OtherTenantID, tickettest.OtherUserID, jobID)
	_, err := app.Exec(ctx, insert, id, tickettest.TenantID, tickettest.UserID, jobID)
	tickettest.Check(t, err)
	for _, login := range []*pgx.Conn{app, worker} {
		expectStorageError(t, login, "42501", "CREATE TABLE app.extra (n bigint)")
		expectStorageError(t, login, "42501", "CREATE TEMP TABLE extra (n bigint)")
		expectStorageError(t, login, "42501", "UPDATE app.ticket_members SET can_export=true")
		expectStorageError(t, login, "42501", "DELETE FROM app.export_runs")
	}
	expectStorageError(t, worker, "42501", "SELECT response FROM app.request_receipt")
	expectStorageError(t, worker, "42501", "UPDATE app.export_runs SET user_id=gen_random_uuid()")
	expectStorageError(t, worker, "42501", "UPDATE app.export_runs SET input='{}'")
	expectStorageError(t, app, "42501", "UPDATE app.export_runs SET input='{}'")
	expectStorageError(t, app, "42501", "SELECT title FROM app.tickets")
	expectStorageError(t, app, "42501", "UPDATE app.export_runs SET status='failed', finalized_at=now(), failure_code='execution_lost'")
	tickettest.Check(t, pgx.BeginFunc(ctx, worker, func(tx pgx.Tx) error {
		var actor exportjob.Actor
		err := tx.QueryRow(ctx, `
			SELECT user_id,tenant_id FROM app.export_runs WHERE export_id=$1 FOR UPDATE`, id).Scan(&actor.UserID, &actor.TenantID)
		if err != nil {
			return err
		}
		var bound bool
		err = tx.QueryRow(ctx, `
			SELECT kind='generate_export' AND queue='ticket_exports' AND args=jsonb_build_object('export_id',$2::text)
			FROM app.river_job WHERE id=$1 FOR UPDATE`, jobID, id).Scan(&bound)
		if err != nil || !bound {
			t.Fatalf("unexpected generation job (%v)", err)
		}
		ok, err := export.LockAccess(ctx, tx, actor)
		if err != nil || !ok {
			t.Fatalf("worker access to eligible export (%v)", err)
		}
		expectStorageError(t, admin, "55P03", `
			SELECT active FROM app.ticket_members WHERE tenant_id=$1 AND user_id=$2 FOR UPDATE NOWAIT`,
			actor.TenantID, actor.UserID)
		return nil
	}))
	const failed = `UPDATE app.export_runs SET status='failed', finalized_at=now()`
	expectStorageError(t, worker, "23514", failed)
	expectStorageError(t, worker, "23514", failed+", failure_code='unknown'")
	expectStorageError(t, worker, "23514", failed+", failure_code='execution_lost', result_bytes='x'")
	tx, err := worker.Begin(ctx)
	tickettest.Check(t, err)
	var refused bool
	tickettest.Check(t, tx.QueryRow(ctx, failed+`, failure_code='access_revoked'
		RETURNING status='failed' AND result_bytes IS NULL AND expires_at IS NULL`).Scan(&refused))
	tickettest.Check(t, tx.Rollback(ctx))
	if !refused {
		t.Fatal("revocation must record failure without a result")
	}
	const publish = `
		UPDATE app.export_runs SET status='succeeded', finalized_at=now(), snapshot_at=now(),
		expires_at=now()+interval '24 hours', size_bytes=$1, result_bytes=$2`
	expectStorageError(t, worker, "23514", publish, 1, nil)
	expectStorageError(t, worker, "23514", publish, 1, []byte("ab"))
	expectStorageError(t, worker, "23514", publish, 1048577, make([]byte, 1048577))
	_, err = worker.Exec(ctx, publish, len(tickettest.ClosedCSV), []byte(tickettest.ClosedCSV))
	tickettest.Check(t, err)
	const cleanup = "UPDATE app.export_runs SET result_bytes=NULL, cleaned_at=clock_timestamp()"
	expectStorageError(t, worker, "23514", cleanup)
	var result []byte
	tickettest.Check(t, app.QueryRow(ctx, "SELECT result_bytes FROM app.export_runs WHERE export_id=$1", id).Scan(&result))
	if string(result) != tickettest.ClosedCSV {
		t.Fatal("published CSV changed before expiry")
	}
	tickettest.Expire(t, admin, id)
	_, err = worker.Exec(ctx, cleanup)
	tickettest.Check(t, err)
	expectStorageError(t, worker, "42501", "DELETE FROM app.river_job WHERE id=$1", jobID)
	tag, err := admin.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", jobID)
	tickettest.Check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("generation job was not cleaned")
	}
	var retained bool
	tickettest.Check(t, app.QueryRow(ctx, `
		SELECT status='succeeded' AND river_job_id=$2 AND size_bytes=$3 AND result_bytes IS NULL
		    AND cleaned_at >= expires_at AND expires_at <= clock_timestamp()
		FROM app.export_runs WHERE export_id=$1`, id, jobID, len(tickettest.ClosedCSV)).Scan(&retained))
	if !retained {
		t.Fatal("cleanup changed the outcome or retained bytes")
	}
	periodic := exportjob.ReconcileArgs{}
	var queued bool
	tickettest.Check(t, worker.QueryRow(ctx, `
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,$2,$3,3) RETURNING kind='reconcile_exports' AND args='{}'`,
		periodic.Kind(), export.Queue, periodic).Scan(&queued))
	if !queued {
		t.Fatal("worker did not enqueue periodic reconciliation")
	}
	for _, conn := range []*pgx.Conn{app, worker} {
		for _, sql := range []string{
			"SELECT assignee_id,revision FROM app.tickets",
			"UPDATE app.tickets SET revision=2",
			"SELECT can_reassign FROM app.ticket_members",
			"SELECT * FROM app.ticket_assignment_change",
			"INSERT INTO app.ticket_assignment_change DEFAULT VALUES",
		} {
			expectStorageError(t, conn, "42501", sql)
		}
		var n int
		tickettest.Check(t, conn.QueryRow(ctx, "SELECT count(can_export) FROM app.ticket_members").Scan(&n))
		if n == 0 {
			t.Fatal("no export memberships")
		}
	}
}

func expectStorageError(t *testing.T, conn *pgx.Conn, state, query string, args ...any) {
	t.Helper()
	_, err := conn.Exec(t.Context(), query, args...)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != state {
		t.Fatalf("%s: expected SQLSTATE %s, got %v", query, state, err)
	}
}
