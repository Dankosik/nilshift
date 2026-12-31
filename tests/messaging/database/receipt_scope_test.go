//go:build integration

package database_test

import (
	"encoding/json/jsontext"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestLegacyReceiptScope(t *testing.T) {
	pg := pgtest.Start(t)
	pg.Prepare(t, "legacy", "app")
	sql(t, connect(t, pg.AdminDSN("legacy")), platformSchema(t, "idempotency", "schema.sql"))
	writer := openPool(t, pg, "legacy_app")
	scope := idempotency.Scope{
		TenantID: uuid.New().String(), PrincipalID: uuid.New().String(),
		Operation: "Legacy Office/Reserve", Key: uuid.New().String(),
	}
	if scope.ValidForReceipt() {
		t.Fatal("legacy operation accepted for a standard command")
	}
	ctx := t.Context()
	check(t, postgres.Transact(ctx, writer, func(tx pgx.Tx) error {
		_, err := idempotency.SaveTx(ctx, tx, scope, idempotency.Receipt{
			ComparisonVersion: 2, Intent: jsontext.Value(`7`),
			ResponseVersion: 3, HTTPStatus: 202, Response: jsontext.Value(`"reserved"`),
		})
		return err
	}))
	saved, err := idempotency.Lookup(ctx, connect(t, pg.DSN("legacy_app")), scope)
	check(t, err)
	if saved.ComparisonVersion != 2 || string(saved.Intent) != "7" || saved.ResponseVersion != 3 ||
		saved.HTTPStatus != 202 || string(saved.Response) != `"reserved"` {
		t.Fatalf("changed historical decision: %+v", saved)
	}
}
