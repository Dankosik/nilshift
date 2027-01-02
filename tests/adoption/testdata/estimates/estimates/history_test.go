//go:build integration

package estimates_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/estimates"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestEstimates(t *testing.T) {
	passwords := make(map[string]string)
	cluster := postgrestest.StartCluster(t, "..", passwords)
	db := cluster.Provision(t, "..")
	control := db.MigratorConn(t)
	reset := func(t *testing.T) {
		t.Helper()
		_, err := control.Exec(t.Context(), "TRUNCATE app.estimate_approvals, app.estimate_history_access, app.estimate_access, app.estimates, app.request_receipt, app.river_job RESTART IDENTITY CASCADE")
		check(t, err)
	}
	t.Run("approval", func(t *testing.T) {
		testApproval(t, db, control)
		reset(t)
	})
	t.Run("management", func(t *testing.T) {
		testManagement(t, db, control)
		reset(t)
	})
	t.Run("history", func(t *testing.T) {
		testApprovalHistory(t, cluster, db, control, passwords["postgres"])
	})
}

func testApprovalHistory(t *testing.T, cluster *postgrestest.Cluster, db *postgrestest.Database, control *pgx.Conn, adminPassword string) {
	cfg := db.App
	cfg.MaxConns = 1
	service, pool := open(t, cfg, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	employee, first := seed(t, control)
	key := uuid.NewV7().String()
	confirmation, err := service.Approve(ctx, employee, key, first)
	check(t, err)
	number, job := pending(t, control, employee, first, key)
	want := estimates.SavedApproval{Review: first, Confirmation: confirmation}
	refuse := func(who estimates.Employee, attempt string, reason error) {
		t.Helper()
		got, err := service.ApprovalByKey(ctx, who, attempt)
		if !errors.Is(err, reason) || got != (estimates.SavedApproval{}) {
			t.Fatalf("private history returned %+v, %v, want %v", got, err, reason)
		}
	}
	refuse(estimates.Employee{}, "", command.ErrDenied)
	refuse(employee, "", command.ErrInvalid)
	refuse(employee, key, command.ErrDenied)
	actor := pool.Config().ConnConfig.Copy()
	actor.User, actor.Password = "postgres", adminPassword
	operator, err := pgx.ConnectConfig(ctx, actor)
	check(t, err)
	defer func() { check(t, operator.Close(ctx)) }()
	type change func(context.Context, pgx.Tx, estimates.Employee, string) error
	permission := func(apply change, who estimates.Employee, review estimates.Review) {
		t.Helper()
		check(t, pgx.BeginFunc(ctx, operator, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL ROLE estimates_history_admin"); err != nil {
				return err
			}
			return apply(ctx, tx, who, review.EstimateID)
		}))
	}
	for _, apply := range []change{estimates.GrantHistory, estimates.RevokeHistory} {
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return apply(ctx, tx, employee, first.EstimateID)
		})
		if !errors.Is(err, command.ErrDenied) {
			t.Fatalf("operator action through app = %v", err)
		}
	}
	manager := estimates.Employee{TenantID: employee.TenantID, ID: uuid.NewV7().String()}
	otherTenant := estimates.Employee{TenantID: uuid.NewV7().String(), ID: employee.ID}
	_, err = control.Exec(ctx, "INSERT INTO app.estimates(tenant_id,id,revision,amount_minor) VALUES($1,$2,3,15500)",
		otherTenant.TenantID, first.EstimateID)
	check(t, err)
	permission(estimates.GrantHistory, otherTenant, first)
	permission(estimates.GrantHistory, manager, first)
	refuse(employee, key, command.ErrDenied)
	_, err = control.Exec(ctx, `INSERT INTO app.estimate_access(tenant_id, estimate_id, employee_id, can_manage)
		VALUES ($1, $2, $3, true)`, manager.TenantID, first.EstimateID, manager.ID)
	check(t, err)
	_, err = service.Revise(ctx, manager, uuid.NewV7().String(), estimates.Revision{EstimateID: first.EstimateID, Revision: 3, AmountMinor: 61000})
	check(t, err)
	permission(estimates.GrantHistory, employee, first)
	saved, err := service.ApprovalByKey(ctx, employee, key)
	check(t, err)
	card, err := service.Current(ctx, employee, first.EstimateID)
	check(t, err)
	if saved != want || saved.Review.Revision != 3 || saved.Confirmation.AmountMinor != 72500 || saved.Confirmation.Number != number ||
		card != (estimates.Card{EstimateID: first.EstimateID, Revision: 4, AmountMinor: 61000}) {
		t.Fatalf("saved %+v, current %+v", saved, card)
	}
	permission(estimates.RevokeHistory, employee, first)
	refuse(employee, key, command.ErrDenied)
	target := estimates.Revocation{EstimateID: first.EstimateID, EmployeeID: employee.ID}
	revokeKey := uuid.NewV7().String()
	_, err = service.Revoke(ctx, manager, revokeKey, target)
	check(t, err)
	refuse(employee, key, command.ErrDenied)
	permission(estimates.GrantHistory, employee, first)
	refuse(employee, uuid.NewV7().String(), command.ErrDenied)
	refuse(manager, key, command.ErrDenied)
	refuse(otherTenant, key, command.ErrDenied)
	if got, err := service.Current(ctx, employee, first.EstimateID); !errors.Is(err, command.ErrDenied) || got != (estimates.Card{}) {
		t.Fatalf("history-only current = %+v, %v", got, err)
	}
	for _, attempt := range []string{key, uuid.NewV7().String()} {
		if got, err := service.Approve(ctx, employee, attempt, first); !errors.Is(err, command.ErrDenied) || got != (estimates.Confirmation{}) {
			t.Fatalf("history-only approval = %+v, %v", got, err)
		}
	}
	_, err = control.Exec(ctx, `REVOKE SELECT ON app.estimates, app.estimate_access, app.request_receipt FROM estimates_app;
		REVOKE INSERT (args) ON app.river_job FROM estimates_app`)
	check(t, err)
	if _, err := service.Current(ctx, employee, first.EstimateID); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("current table refusal = %v", err)
	}
	postgrestest.PSQL(t, cluster.Container, "estimates", "ALTER ROLE estimates_app IN DATABASE estimates SET default_transaction_read_only = on")
	readPool, err := postgres.NewPrimaryReadPool(ctx, "estimates", cfg)
	check(t, err)
	defer readPool.Close()
	var readOnly bool
	check(t, readPool.QueryRow(ctx, "SELECT current_setting('transaction_read_only')::boolean").Scan(&readOnly))
	if !readOnly {
		t.Fatal("expected a read-only primary session")
	}
	reader, checks, err := estimates.AttachHistory(readPool)
	check(t, err)
	check(t, checks.Startup(ctx))
	if !checks.Ready(ctx) {
		t.Fatal("history needs unrelated privileges")
	}
	if got, err := reader.ApprovalByKey(ctx, employee, key); err != nil || got != want {
		t.Fatalf("independent history = %+v, %v", got, err)
	}
	_, err = control.Exec(ctx, "REVOKE SELECT ON app.estimate_history_access FROM estimates_app")
	check(t, err)
	if checks.Ready(ctx) {
		t.Fatal("history is ready without grant lookup")
	}
	if got, err := reader.ApprovalByKey(ctx, employee, key); !postgres.IsInsufficientPrivilege(err) || got != (estimates.SavedApproval{}) {
		t.Fatalf("grant lookup failure = %+v, %v", got, err)
	}
	_, err = control.Exec(ctx, "GRANT SELECT ON app.estimate_history_access TO estimates_app")
	check(t, err)
	if !checks.Ready(ctx) {
		t.Fatal("history did not recover")
	}
	permission(estimates.RevokeHistory, employee, first)
	if got, err := reader.ApprovalByKey(ctx, employee, key); !errors.Is(err, command.ErrDenied) || got != (estimates.SavedApproval{}) {
		t.Fatalf("revoked history = %+v, %v", got, err)
	}
	if n, j := pending(t, control, employee, first, key); n != number || j != job {
		t.Fatal("reading history replaced the approval or notice")
	}
	postgrestest.PSQL(t, cluster.Container, "estimates", "ALTER ROLE estimates_app IN DATABASE estimates RESET default_transaction_read_only")
	_, err = control.Exec(ctx, `GRANT SELECT ON app.estimates, app.estimate_access, app.request_receipt TO estimates_app;
		GRANT INSERT (args) ON app.river_job TO estimates_app`)
	check(t, err)
	second := seedReview(t, control, employee)
	secondKey := uuid.NewV7().String()
	alternate, err := service.Approve(ctx, employee, secondKey, second)
	check(t, err)
	permission(estimates.GrantHistory, employee, second)
	refuse(employee, key, command.ErrDenied)
	if got, err := service.ApprovalByKey(ctx, employee, secondKey); err != nil ||
		got != (estimates.SavedApproval{Review: second, Confirmation: alternate}) {
		t.Fatalf("other estimate history = %+v, %v", got, err)
	}
	restoreMembership := func() {
		t.Helper()
		_, err := control.Exec(ctx, `INSERT INTO app.estimate_access(tenant_id, estimate_id, employee_id, can_approve)
			VALUES ($1, $2, $3, true)`, employee.TenantID, first.EstimateID, employee.ID)
		check(t, err)
	}
	restoreMembership()
	refuse(employee, key, command.ErrDenied)
	permission(estimates.GrantHistory, employee, first)
	memberOnly, err := service.Revoke(ctx, manager, uuid.NewV7().String(), target)
	check(t, err)
	if memberOnly.Replayed() {
		t.Fatal("expected a fresh membership revocation")
	}
	if got, err := service.ApprovalByKey(ctx, employee, key); err != nil || got != want {
		t.Fatalf("membership-only revocation lost history = %+v, %v", got, err)
	}
	restoreMembership()
	confirmBoth := func() {
		t.Helper()
		if got, err := service.Current(ctx, employee, first.EstimateID); err != nil || got != card {
			t.Fatalf("expected membership = %+v, %v", got, err)
		}
		if got, err := service.ApprovalByKey(ctx, employee, key); err != nil || got != want {
			t.Fatalf("expected original approval = %+v, %v", got, err)
		}
	}
	membership, err := service.Revoke(ctx, manager, revokeKey, target)
	check(t, err)
	if !membership.Replayed() {
		t.Fatal("expected historical membership decision")
	}
	confirmBoth()
	if _, err := service.RevokeAll(ctx, employee, revokeKey, target); !errors.Is(err, command.ErrDenied) {
		t.Fatalf("unauthorized full revocation = %v", err)
	}
	_, err = control.Exec(ctx, "REVOKE DELETE ON app.estimate_history_access FROM estimates_app")
	check(t, err)
	if got, err := service.RevokeAll(ctx, manager, revokeKey, target); !postgres.IsInsufficientPrivilege(err) || got != (command.Result[estimates.Revocation]{}) {
		t.Fatalf("full revocation without history deletion = %+v, %v", got, err)
	}
	confirmBoth()
	_, err = control.Exec(ctx, "GRANT DELETE ON app.estimate_history_access TO estimates_app")
	check(t, err)
	revoked, err := service.RevokeAll(ctx, manager, revokeKey, target)
	check(t, err)
	if revoked.Replayed() || revoked.Body() != target {
		t.Fatalf("full revocation confused with membership-only decision: %+v", revoked)
	}
	refuse(employee, key, command.ErrDenied)
	if got, err := service.Current(ctx, employee, first.EstimateID); !errors.Is(err, command.ErrDenied) || got != (estimates.Card{}) {
		t.Fatalf("current after full revocation = %+v, %v", got, err)
	}
	if got, err := service.ApprovalByKey(ctx, employee, secondKey); err != nil || got.Confirmation != alternate {
		t.Fatalf("unrelated grant affected by revocation = %+v, %v", got, err)
	}
	restoreMembership()
	refuse(employee, key, command.ErrDenied)
	permission(estimates.GrantHistory, employee, first)
	replayed, err := service.RevokeAll(ctx, manager, revokeKey, target)
	check(t, err)
	if !replayed.Replayed() || replayed.Body() != target {
		t.Fatalf("full revocation replay = %+v", replayed)
	}
	confirmBoth()
	_, err = control.Exec(ctx, "UPDATE app.estimate_access SET can_manage=false WHERE employee_id=$1", manager.ID)
	check(t, err)
	if _, err := service.RevokeAll(ctx, manager, revokeKey, target); !errors.Is(err, command.ErrDenied) {
		t.Fatalf("revoked manager replay = %v", err)
	}
	confirmBoth()
	var unchanged bool
	check(t, control.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.estimate_approvals)=2
		AND (SELECT count(*) FROM app.river_job)=2
		AND EXISTS (SELECT FROM app.river_job WHERE id=$1 AND args=jsonb_build_object('number',$2::bigint))`,
		job, number).Scan(&unchanged))
	if !unchanged {
		t.Fatal("history access changed stored approvals or notice obligations")
	}
}
