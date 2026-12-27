//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

type database struct {
	cluster *pgtest.Cluster
	admin   *pgx.Conn
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		check(t, conn.Close(ctx))
	})
	return conn
}

func newDatabase(t *testing.T) database {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "attachments", "app,worker")
	return database{cluster, connect(t, cluster.AdminDSN("attachments"))}
}

func (db database) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := db.admin.Exec(t.Context(), sql, args...)
	check(t, err)
}

func reject(t *testing.T, db *pgx.Conn, code, sql string, args ...any) {
	t.Helper()
	_, err := db.Exec(t.Context(), sql, args...)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != code {
		t.Fatalf("want SQLSTATE %s, got %v", code, err)
	}
}

func TestUploadSchema(t *testing.T) {
	db := newDatabase(t)
	db.exec(t, "GRANT SELECT(response) ON app.request_receipt TO attachments_worker")
	if out, err := db.cluster.Migration(t, "..", "attachments").CombinedOutput(); err == nil || string(out) != "migration_postconditions check=SchemaVerifySQL[2] cause=\"expected true\"\n" {
		t.Fatalf("receipt exposed to worker: %v %s", err, out)
	}
	db.exec(t, "REVOKE SELECT(response) ON app.request_receipt FROM attachments_worker")
	if out, err := db.cluster.Migration(t, "..", "attachments").CombinedOutput(); err != nil {
		t.Fatalf("repeat migration: %v %s", err, out)
	}
	tenant, ticket := uuid.New().String(), uuid.New().String()
	db.exec(t, "INSERT INTO app.ticket VALUES ($1,$2)", tenant, ticket)
	const insert = `INSERT INTO app.attachment_upload
 (tenant_id,ticket_id,upload_id,created_by,object_key,expected_size,expected_sha256,display_name,created_at,expires_at)
 VALUES ($1,$2,gen_random_uuid(),gen_random_uuid(),'fixture',1,decode(repeat('00',32),'hex'),'file',
 now()-interval '2 hours',now()-interval '1 hour')`
	reject(t, db.admin, pgerrcode.ForeignKeyViolation, insert, uuid.New().String(), ticket)
	db.exec(t, insert, tenant, ticket)
	reject(t, db.admin, pgerrcode.UniqueViolation, insert, tenant, ticket)
	for _, role := range []string{"attachments_app", "attachments_worker"} {
		conn := connect(t, db.cluster.DSN(role))
		reject(t, conn, pgerrcode.InsufficientPrivilege, "CREATE TABLE app.forbidden (id integer)")
		reject(t, conn, pgerrcode.InsufficientPrivilege, "UPDATE app.attachment_upload SET object_key='changed'")
	}
	worker := connect(t, db.cluster.DSN("attachments_worker"))
	reject(t, worker, pgerrcode.InsufficientPrivilege, "SELECT response FROM app.request_receipt")
	reject(t, worker, pgerrcode.InsufficientPrivilege, "UPDATE app.attachment_upload SET version_id='other'")
	ctx := t.Context()
	tx, err := worker.Begin(ctx)
	check(t, err)
	count, err := cleanup.Expire(ctx, tx, 1)
	check(t, err)
	var expired bool
	check(t, tx.QueryRow(ctx, `SELECT state='expired' FROM app.attachment_upload WHERE object_key='fixture'`).Scan(&expired))
	if count.Expired != 1 || !expired {
		t.Fatal("wrong expiry target")
	}
	check(t, postgres.Rollback(ctx, tx))
	reject(t, db.admin, pgerrcode.CheckViolation, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=created_at`)
	reject(t, db.admin, pgerrcode.CheckViolation, `UPDATE app.attachment_upload SET state='verified',version_id='v1',size=2,sha256=expected_sha256`)
	reject(t, db.admin, pgerrcode.CheckViolation, `UPDATE app.attachment_upload SET state='verified',version_id='v1',size=expected_size,sha256=sha256('wrong'::bytea)`)
	for _, version := range []string{"NULL", "''", "'null'"} {
		reject(t, db.admin, pgerrcode.CheckViolation, `UPDATE app.attachment_upload SET state='verified',size=expected_size,
 sha256=expected_sha256,version_id=`+version)
	}
	db.exec(t, `UPDATE app.attachment_upload SET state='verified',size=expected_size,sha256=expected_sha256,version_id='v1'`)
	reject(t, db.admin, pgerrcode.CheckViolation, "UPDATE app.attachment_upload SET version_id='v2'")
	db.exec(t, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=created_at`)
	reject(t, worker, pgerrcode.CheckViolation, `UPDATE app.attachment_upload SET state='expired'`)
}
