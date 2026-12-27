//go:build integration

package integration_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
)

func TestTicketMigrations(t *testing.T) {
	db := pgtest.Start(t)
	db.Provision(t, "..", "tickets", "app,worker")
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	var empty bool
	if err := admin.QueryRow(t.Context(), `
		SELECT NOT EXISTS (TABLE app.ticket_users)
		    AND NOT EXISTS (TABLE app.tickets)
		    AND NOT EXISTS (TABLE app.ticket_exports)`).Scan(&empty); err != nil || !empty {
		t.Fatalf("unexpected bootstrap data: %v", err)
	}
	out, err := db.Migration(t, "..", "tickets").CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte("applied=0")) {
		t.Fatalf("repeat migration: %s (%v)", out, err)
	}
	for _, drift := range []struct{ change, restore string }{
		{
			"ALTER VIEW app.export_runs RESET (security_invoker)",
			"ALTER VIEW app.export_runs SET (security_invoker=true)",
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
			`REVOKE INSERT ON app.ticket_assignment_change FROM tickets_app;
			 GRANT INSERT(tenant_id,ticket_id,revision,actor_id,previous_assignee_id,new_assignee_id,
			              intermediary_peer,intermediary_client_id) ON app.ticket_assignment_change TO tickets_app`,
		},
		{
			"REVOKE UPDATE (lock_anchor) ON app.ticket_members FROM tickets_worker",
			"GRANT UPDATE (lock_anchor) ON app.ticket_members TO tickets_worker",
		},
	} {
		_, err = admin.Exec(t.Context(), drift.change)
		tickettest.Check(t, err)
		out, err = db.Migration(t, "..", "tickets").CombinedOutput()
		if err == nil || !bytes.Contains(out, []byte("migration_postconditions")) {
			t.Fatalf("expected refusal after %s: %s (%v)", drift.change, out, err)
		}
		_, err = admin.Exec(t.Context(), drift.restore)
		tickettest.Check(t, err)
		if out, err = db.Migration(t, "..", "tickets").CombinedOutput(); err != nil {
			t.Fatalf("after restoring access: %s (%v)", out, err)
		}
	}
}

func TestTicketAccess(t *testing.T) {
	db := tickettest.Start(t)
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, db.DSN("tickets_app"))
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	for _, caller := range []struct{ issuer, subject, user string }{
		{tickettest.Issuer, tickettest.Subject, tickettest.UserID},
		{tickettest.Issuer, tickettest.OtherSubject, tickettest.OtherUserID},
		{tickettest.OtherIssuer, tickettest.Subject, tickettest.ForeignUserID},
		{tickettest.Issuer, tickettest.Subject, tickettest.UserID},
	} {
		pool.Reset()
		got, err := export.Resolve(ctx, pool, caller.issuer, caller.subject)
		if err != nil || got != caller.user {
			t.Fatalf("caller %v resolved to %q (%v)", caller, got, err)
		}
	}
	if _, err := export.Resolve(ctx, pool, tickettest.OtherIssuer, tickettest.OtherSubject); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unknown identity: %v", err)
	}
	assertAccess := func(tenant, user string, want bool) {
		t.Helper()
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			got, err := export.LockAccess(ctx, tx, exportjob.Actor{TenantID: tenant, UserID: user})
			if got != want {
				t.Errorf("access for %s/%s = %v, want %v", tenant, user, got, want)
			}
			return err
		})
		tickettest.Check(t, err)
	}
	assertAccess(tickettest.TenantID, tickettest.UserID, true)
	assertAccess(tickettest.OtherTenantID, tickettest.OtherUserID, false)
	for _, active := range []bool{false, true} {
		_, err := admin.Exec(ctx, `
			UPDATE app.ticket_members SET active=$3, can_export=NOT $3 WHERE tenant_id=$1 AND user_id=$2`,
			tickettest.TenantID, tickettest.UserID, active)
		tickettest.Check(t, err)
		assertAccess(tickettest.TenantID, tickettest.UserID, false)
		assertAccess(tickettest.OtherTenantID, tickettest.UserID, true)
		assertAccess(tickettest.TenantID, tickettest.OtherUserID, true)
	}
}

func TestTicketStorage(t *testing.T) {
	db := tickettest.Start(t)
	ctx := t.Context()
	app := tickettest.Connect(t, db.DSN("tickets_app"))
	worker := tickettest.Connect(t, db.DSN("tickets_worker"))
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	const id = "019a0000-0000-7000-8000-000000000301"
	args := export.GenerateArgs{ExportID: id}
	var jobID int64
	tickettest.Check(t, app.QueryRow(ctx, `
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,$2,$3,3) RETURNING id`, args.Kind(), export.Queue, args).Scan(&jobID))
	const insert = `
		INSERT INTO app.ticket_exports
		    (export_id,tenant_id,user_id,intent_version,format,filter_status,river_job_id)
		VALUES ($1,$2,$3,1,'csv','closed',$4)`
	expectStorageError(t, worker, "42501", insert, id, tickettest.TenantID, tickettest.UserID, jobID)
	expectStorageError(t, app, "23503", insert, id, tickettest.OtherTenantID, tickettest.OtherUserID, jobID)
	_, err := app.Exec(ctx, insert, id, tickettest.TenantID, tickettest.UserID, jobID)
	tickettest.Check(t, err)
	for _, login := range []*pgx.Conn{app, worker} {
		expectStorageError(t, login, "42501", "CREATE TABLE app.extra (n bigint)")
		expectStorageError(t, login, "42501", "CREATE TEMP TABLE extra (n bigint)")
		expectStorageError(t, login, "42501", "UPDATE app.ticket_members SET can_export=true")
		expectStorageError(t, login, "42501", "DELETE FROM app.ticket_exports")
	}
	expectStorageError(t, worker, "42501", "SELECT response FROM app.request_receipt")
	expectStorageError(t, worker, "42501", "UPDATE app.ticket_exports SET user_id=gen_random_uuid()")
	expectStorageError(t, worker, "42501", "UPDATE app.export_runs SET user_id=gen_random_uuid()")
	expectStorageError(t, app, "42501", "SELECT input FROM app.export_runs")
	other := tickettest.Connect(t, db.DSN("tickets_worker"))
	for _, pair := range [][2]string{{"ticket_exports", "export_runs"}, {"export_runs", "ticket_exports"}} {
		tickettest.Check(t, pgx.BeginFunc(ctx, worker, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "SELECT FROM app."+pair[0]+" FOR UPDATE")
			tickettest.Check(t, err)
			expectStorageError(t, other, "55P03", "SELECT FROM app."+pair[1]+" FOR UPDATE NOWAIT")
			tag, err := other.Exec(ctx, "UPDATE app."+pair[1]+" SET status='failed', failure_code='execution_lost', finalized_at=now() WHERE export_id IN (SELECT export_id FROM app."+pair[1]+" FOR UPDATE SKIP LOCKED)")
			if err != nil || tag.RowsAffected() != 0 {
				t.Fatalf("concurrent finalization via %s: %v, %v", pair[1], tag, err)
			}
			return nil
		}))
	}
	expectStorageError(t, app, "42501", "SELECT title FROM app.tickets")
	expectStorageError(t, app, "42501", "UPDATE app.ticket_exports SET status='failed', finalized_at=now(), failure_code='execution_lost'")
	tickettest.Check(t, pgx.BeginFunc(ctx, worker, func(tx pgx.Tx) error {
		var actor exportjob.Actor
		err := tx.QueryRow(ctx, `
			SELECT user_id,tenant_id FROM app.ticket_exports WHERE export_id=$1 FOR UPDATE`, id).Scan(&actor.UserID, &actor.TenantID)
		if err != nil {
			return err
		}
		var bound bool
		err = tx.QueryRow(ctx, `
			SELECT kind='tickets_generate_export' AND queue='ticket_exports' AND args=jsonb_build_object('export_id',$2::text)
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
		_, err = tx.Exec(ctx, `
			UPDATE app.ticket_exports SET generation=1,lease_until=clock_timestamp()+interval '1 minute'
			WHERE export_id=$1`, id)
		return err
	}))
	const failed = `UPDATE app.ticket_exports SET status='failed', finalized_at=now(), lease_until=NULL`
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
		UPDATE app.ticket_exports SET status='succeeded', finalized_at=now(), snapshot_at=now(),
		expires_at=now()+interval '24 hours', lease_until=NULL, size_bytes=$1, result_bytes=$2`
	expectStorageError(t, worker, "23514", publish, 1, nil)
	expectStorageError(t, worker, "23514", publish, 1, []byte("ab"))
	expectStorageError(t, worker, "23514", publish, 1048577, make([]byte, 1048577))
	_, err = worker.Exec(ctx, publish, len(tickettest.ClosedCSV), []byte(tickettest.ClosedCSV))
	tickettest.Check(t, err)
	const cleanup = "UPDATE app.ticket_exports SET result_bytes=NULL, cleaned_at=clock_timestamp()"
	expectStorageError(t, worker, "23514", cleanup)
	var result []byte
	tickettest.Check(t, app.QueryRow(ctx, "SELECT result_bytes FROM app.ticket_exports WHERE export_id=$1", id).Scan(&result))
	if string(result) != tickettest.ClosedCSV {
		t.Fatal("published CSV changed before expiry")
	}
	tickettest.Expire(t, admin, id)
	_, err = worker.Exec(ctx, cleanup)
	tickettest.Check(t, err)
	tag, err := worker.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", jobID)
	tickettest.Check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("generation job was not cleaned")
	}
	var retained bool
	tickettest.Check(t, app.QueryRow(ctx, `
		SELECT status='succeeded' AND river_job_id=$2 AND size_bytes=$3 AND result_bytes IS NULL
		    AND cleaned_at >= expires_at AND expires_at <= clock_timestamp()
		FROM app.ticket_exports WHERE export_id=$1`, id, jobID, len(tickettest.ClosedCSV)).Scan(&retained))
	if !retained {
		t.Fatal("cleanup changed the outcome or retained bytes")
	}
	periodic := export.ReconcileArgs{}
	var queued bool
	tickettest.Check(t, worker.QueryRow(ctx, `
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,$2,$3,3) RETURNING kind='tickets_reconcile_exports' AND args='{}'`,
		periodic.Kind(), export.Queue, periodic).Scan(&queued))
	if !queued {
		t.Fatal("worker did not enqueue periodic reconciliation")
	}
}

func expectStorageError(t *testing.T, conn *pgx.Conn, state, query string, args ...any) {
	t.Helper()
	_, err := conn.Exec(t.Context(), query, args...)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != state {
		t.Fatalf("%s: expected SQLSTATE %s, got %v", query, state, err)
	}
}
