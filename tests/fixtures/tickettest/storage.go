//go:build integration

package tickettest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
)

const (
	TenantID      = "019a0000-0000-7000-8000-000000000101"
	OtherTenantID = "019a0000-0000-7000-8000-000000000102"
	UserID        = "019a0000-0000-7000-8000-000000000201"
	OtherUserID   = "019a0000-0000-7000-8000-000000000202"
	ForeignUserID = "019a0000-0000-7000-8000-000000000203"
	Issuer        = "https://issuer.example.test"
	OtherIssuer   = "https://other.example.test"
	Subject       = "alice"
	OtherSubject  = "bob"

	ClosedCSV = "ticket_id,status,title\n1,closed,\"Login, again\"\n3,closed,\"A \"\"quoted\"\"\nline\"\n"
	OpenCSV   = "ticket_id,status,title\n2,open,Delivery\n"
)

func Check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func Connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	Check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := conn.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return conn
}

func Start(t *testing.T) *pgtest.Cluster {
	t.Helper()
	ctx := t.Context()
	mod, err := exec.CommandContext(ctx, "go", "env", "GOMOD").Output()
	Check(t, err)
	root := filepath.Dir(strings.TrimSpace(string(mod)))
	if _, err := os.Stat(filepath.Join(root, "deploy", "postgres.sql")); err != nil {
		if parent := filepath.Dir(root); parent != root {
			if _, err := os.Stat(filepath.Join(parent, "deploy", "postgres.sql")); err == nil {
				root = parent
			}
		}
	}
	db := pgtest.StartFrom(t, root)
	db.Provision(t, filepath.Join(root, "tests", "integration", "tickets"))
	SeedExports(t, Connect(t, db.AdminDSN("tickets")))
	return db
}

func SeedExports(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	ctx := t.Context()
	_, err := admin.Exec(ctx, `
		INSERT INTO app.ticket_users (user_id,issuer,subject)
		VALUES ($1,$4,$6), ($2,$4,$7), ($3,$5,$6)`,
		UserID, OtherUserID, ForeignUserID, Issuer, OtherIssuer, Subject, OtherSubject)
	Check(t, err)
	_, err = admin.Exec(ctx, `
		INSERT INTO app.ticket_members (tenant_id,user_id,active,can_export)
		VALUES ($1,$3,true,true), ($2,$3,true,true), ($1,$4,true,true), ($1,$5,true,true)`,
		TenantID, OtherTenantID, UserID, OtherUserID, ForeignUserID)
	Check(t, err)
	_, err = admin.Exec(ctx, `
		INSERT INTO app.tickets (tenant_id,ticket_id,status,title)
		VALUES ($1,3,'closed',E'A "quoted"\nline'), ($1,2,'open','Delivery'),
		       ($1,1,'closed','Login, again'), ($2,1,'closed','Other tenant')`,
		TenantID, OtherTenantID)
	Check(t, err)
}

func Expire(t *testing.T, admin *pgx.Conn, exportID string) {
	t.Helper()
	tag, err := admin.Exec(t.Context(), `
		UPDATE app.export_runs
		SET created_at=created_at-interval '24 hours', snapshot_at=snapshot_at-interval '24 hours',
		    finalized_at=finalized_at-interval '24 hours', expires_at=expires_at-interval '24 hours'
		WHERE export_id=$1 AND status='succeeded' AND expires_at>clock_timestamp()`, exportID)
	Check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected one unexpired export")
	}
}
