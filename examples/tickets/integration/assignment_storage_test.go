//go:build integration

package integration_test

import (
	"io/fs"
	"testing"
	"testing/fstest"
	"uuid"

	"example.com/backend/examples/tickets"
	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/examples/tickets/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
)

func TestAssignmentUpgrade(t *testing.T) {
	ctx := t.Context()
	db := pgtest.Start(t)
	db.Prepare(t, "tickets", "app,worker")
	opts := tickets.Migrations()
	opts.Config = db.Config("tickets_migrator")
	files := fstest.MapFS{}
	for _, file := range []string{"00001_receipt.sql", "00002_river.sql", "00003_enqueue.sql", "00004_exports.sql"} {
		data, err := fs.ReadFile(opts.Base.FS, "migrations/"+file)
		tickettest.Check(t, err)
		files[file] = &fstest.MapFile{Data: data}
	}
	legacy := migrate.WithReceiptVerification(jobsmigrate.AppProducer("tickets", migrate.Input{FS: files}))
	legacy.Config = opts.Config
	legacy.Checks = append([]migrate.Check{{Name: "legacy.cleanup", SQL: "SELECT has_table_privilege('tickets_worker','app.river_job','DELETE')"}}, legacy.Checks[1:]...)
	_, err := migrate.Run(ctx, legacy)
	tickettest.Check(t, err)
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	tickettest.SeedExports(t, admin)

	first := startInput{
		actor:   svc.Actor{TenantID: tickettest.TenantID, UserID: tickettest.UserID},
		key:     uuid.NewV7().String(),
		request: api.StartTicketExportRequest{Format: api.Csv, Filters: api.TicketFilters{Status: api.Closed}},
	}
	legacyApp := tickettest.Connect(t, db.DSN("tickets_app"))
	accept := func(key string) string {
		t.Helper()
		id := uuid.NewV7().String()
		_, err := legacyApp.Exec(ctx, `WITH job AS (
			INSERT INTO app.river_job (kind,queue,args,max_attempts)
			VALUES ('tickets_generate_export','ticket_exports',jsonb_build_object('export_id',$1::uuid),10) RETURNING id
		), run AS (
			INSERT INTO app.ticket_exports (export_id,tenant_id,user_id,intent_version,format,filter_status,river_job_id)
			SELECT $1,$2,$3,1,'csv','closed',id FROM job RETURNING export_id
		)
		INSERT INTO app.request_receipt (tenant_id,principal_id,operation,idempotency_key,comparison_version,intent,response_version,http_status,response)
		SELECT $2,$3,'tickets.export.start',$4,1,'{"format":"csv","filters":{"status":"closed"}}',1,202,
			jsonb_build_object('export_id',export_id) FROM run`, id, first.actor.TenantID, first.actor.UserID, key)
		tickettest.Check(t, err)
		return id
	}
	ready := accept(first.key)
	legacyWorker := tickettest.Connect(t, db.DSN("tickets_worker"))
	_, err = legacyWorker.Exec(ctx, `WITH published AS (
		UPDATE app.ticket_exports SET generation=1, status='succeeded',
		    snapshot_at=now(), finalized_at=now(), expires_at=now()+interval '24 hours',
		    result_bytes=$2, size_bytes=octet_length($2::bytea)
		WHERE export_id=$1 RETURNING river_job_id
	)
	UPDATE app.river_job SET state='completed', finalized_at=now()
	WHERE id IN (SELECT river_job_id FROM published)`, ready, []byte(tickettest.ClosedCSV))
	tickettest.Check(t, err)
	next := first
	next.key = uuid.NewV7().String()
	pending := accept(next.key)
	writer, err := legacyWorker.Begin(ctx)
	tickettest.Check(t, err)
	defer func() { _ = writer.Rollback(ctx) }()
	var jobID int64
	tickettest.Check(t, writer.QueryRow(ctx, `UPDATE app.ticket_exports SET generation=1,lease_until=now()
		WHERE export_id=$1 RETURNING river_job_id`, pending).Scan(&jobID))
	if _, err := migrate.Run(ctx, opts); err == nil {
		t.Fatal("transfer completed while a legacy writer held the export")
	}
	var untouched bool
	tickettest.Check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS (TABLE app.export_runs)
		AND (SELECT count(*)=2 FROM app.ticket_exports)
		AND (SELECT count(*)=2 FROM app.river_job WHERE kind='tickets_generate_export')`).Scan(&untouched))
	if !untouched {
		t.Fatal("interrupted transfer split the export history")
	}
	tickettest.Check(t, writer.Commit(ctx))

	extraKey := uuid.NewV7().String()
	_, err = admin.Exec(ctx, `INSERT INTO app.request_receipt
		(tenant_id,principal_id,operation,idempotency_key,comparison_version,intent,response_version,http_status,response)
		SELECT tenant_id,principal_id,operation,$1,comparison_version,intent,response_version,http_status,response
		FROM app.request_receipt WHERE idempotency_key=$2`, extraKey, first.key)
	tickettest.Check(t, err)
	if _, err := migrate.Run(ctx, opts); err == nil {
		t.Fatal("migration chose between two receipts for one run")
	}
	var rolledBack bool
	tickettest.Check(t, admin.QueryRow(ctx, `SELECT count(*)=2 AND bool_and(intent_version=1 AND NOT input ? 'request')
		FROM app.export_runs`).Scan(&rolledBack))
	if !rolledBack {
		t.Fatal("ambiguous migration partially rebound retained runs")
	}
	_, err = admin.Exec(ctx, "DELETE FROM app.request_receipt WHERE idempotency_key=$1", extraKey)
	tickettest.Check(t, err)
	applied, err := migrate.Run(ctx, opts)
	if err != nil || applied == 0 {
		t.Fatalf("expected assignment migration: applied=%d err=%v", applied, err)
	}
	applied, err = migrate.Run(ctx, opts)
	if err != nil || applied != 0 {
		t.Fatalf("repeat migration: applied=%d err=%v", applied, err)
	}
	var preserved bool
	tickettest.Check(t, admin.QueryRow(ctx, `
		SELECT count(*)=4 AND bool_and(assignee_id IS NULL AND revision=1)
		  AND NOT EXISTS (TABLE app.ticket_assignment_change)
		  AND (SELECT count(*)=4 AND bool_and(active AND can_export AND NOT can_view
		       AND NOT can_reassign AND NOT can_view_history) FROM app.ticket_members)
		FROM app.tickets`).Scan(&preserved))
	if !preserved {
		t.Fatal("migration changed existing membership or invented an assignment")
	}
	var migrated bool
	tickettest.Check(t, admin.QueryRow(ctx, `SELECT to_regclass('app.ticket_exports') IS NULL
		AND to_regclass('app.legacy_ticket_exports') IS NULL
		AND EXISTS (SELECT FROM app.export_runs WHERE export_id=$1 AND river_job_id=$2 AND status='pending')`, pending, jobID).Scan(&migrated))
	if !migrated {
		t.Fatal("export transfer left legacy storage or lost the pending job")
	}
	service := startService(t, db.Config("tickets_app"), true)
	checkCSV := func(id string) {
		t.Helper()
		csv, err := service.File(ctx, first.actor, id)
		if err != nil || string(csv) != tickettest.ClosedCSV {
			t.Fatalf("unexpected CSV for %s: %q, %v", id, csv, err)
		}
	}
	tickettest.Check(t, service.CheckAccess(ctx))
	tickettest.Check(t, service.CheckSchema(ctx))
	if first.run(ctx, service).accepted(t, idempotency.OutcomeReplayed) != ready ||
		next.run(ctx, service).accepted(t, idempotency.OutcomeReplayed) != pending {
		t.Fatal("migration changed export receipts")
	}
	checkCSV(ready)
	worker := tickettest.StartWorker(t, db.Config("tickets_worker"))
	waitPublished(t, admin, worker, pending)
	checkCSV(pending)
	checkObligations(t, admin, 2)
}

func TestAssignmentStorage(t *testing.T) {
	ctx := t.Context()
	db := tickettest.Start(t)
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	tickettest.SeedAssignments(t, admin)
	app := tickettest.Connect(t, db.DSN("tickets_app"))
	worker := tickettest.Connect(t, db.DSN("tickets_worker"))
	const (
		tenant = tickettest.TenantID
		insert = `INSERT INTO app.ticket_assignment_change
			(tenant_id,ticket_id,revision,actor_id,previous_assignee_id,new_assignee_id,intermediary_peer,intermediary_client_id)
			VALUES ($1,42,18,$2,$3,$4,$5,$6)`
	)
	expectStorageError(t, worker, "42501", "SELECT assignee_id FROM app.tickets")
	expectStorageError(t, worker, "42501", "SELECT revision FROM app.tickets")
	expectStorageError(t, worker, "42501", "SELECT can_reassign FROM app.ticket_members")
	expectStorageError(t, worker, "42501", "SELECT actor_id FROM app.ticket_assignment_change")
	expectStorageError(t, app, "42501", "UPDATE app.ticket_members SET can_reassign=true")
	expectStorageError(t, app, "42501", "UPDATE app.ticket_assignment_change SET actor_id=gen_random_uuid()")
	expectStorageError(t, app, "42501", "DELETE FROM app.ticket_assignment_change")
	expectStorageError(t, app, "42501", "TRUNCATE app.ticket_assignment_change")
	expectStorageError(t, app, "42501", `INSERT INTO app.ticket_assignment_change
		(tenant_id,ticket_id,revision,actor_id,previous_assignee_id,new_assignee_id,recorded_at)
		VALUES ($1,42,18,$2,$3,$4,now())`, tenant, tickettest.U7, tickettest.A, tickettest.B)
	expectStorageError(t, app, "23514", "UPDATE app.tickets SET revision=0")
	expectStorageError(t, app, "23503", "UPDATE app.tickets SET assignee_id=$1 WHERE tenant_id=$2",
		tickettest.B, tickettest.OtherTenantID)
	expectStorageError(t, app, "23503", insert, tickettest.OtherTenantID, tickettest.U7, tickettest.A, tickettest.B, nil, nil)
	expectStorageError(t, app, "23514", insert, tenant, tickettest.U7, tickettest.A, tickettest.A, nil, nil)
	for _, pair := range [][2]any{{"portal", nil}, {nil, "client"}, {"", "client"}, {"portal", " "}} {
		expectStorageError(t, app, "23514", insert, tenant, tickettest.U7, tickettest.A, tickettest.B, pair[0], pair[1])
	}

	tx, err := app.Begin(ctx)
	tickettest.Check(t, err)
	var changed bool
	tickettest.Check(t, tx.QueryRow(ctx, `
		UPDATE app.tickets SET assignee_id=$2,revision=revision+1 WHERE tenant_id=$1 AND ticket_id=42
		RETURNING old.assignee_id=$3 AND old.revision=17 AND new.assignee_id=$2 AND new.revision=18`,
		tenant, tickettest.B, tickettest.A).Scan(&changed))
	var recorded bool
	tickettest.Check(t, tx.QueryRow(ctx, insert+` RETURNING recorded_at BETWEEN now() AND clock_timestamp()`,
		tenant, tickettest.U7, tickettest.A, tickettest.B, "portal", "client").Scan(&recorded))
	if !changed || !recorded {
		t.Fatal("expected a transition from A/17 to B/18 and database time")
	}
	expectStorageError(t, app, "23505", insert, tenant, tickettest.U7, tickettest.A, tickettest.B, nil, nil)
	tickettest.Check(t, tx.Rollback(ctx))
	var intact bool
	tickettest.Check(t, app.QueryRow(ctx, `
		SELECT count(*)=2 AND bool_and((tenant_id=$1 AND assignee_id=$2 AND revision=17)
			OR (tenant_id=$3 AND assignee_id=$4 AND revision=9))
			AND NOT EXISTS (TABLE app.ticket_assignment_change)
		FROM app.tickets WHERE ticket_id=42`, tenant, tickettest.A, tickettest.OtherTenantID, tickettest.C).Scan(&intact))
	if !intact {
		t.Fatal("unexpected state after rollback")
	}
}
