//go:build integration

package estimates_test

import (
	"errors"
	"math"
	"net/http"
	"testing"
	"uuid"

	"example.com/backend/estimates"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestManagement(t *testing.T) {
	db := postgrestest.Start(t, "../cmd/migrate")
	control := db.MigratorConn(t)
	employee, review := seed(t, control)
	cfg := db.App
	cfg.MaxConns = 1
	service, _ := open(t, cfg, nil)
	ctx := t.Context()
	approvalKey := uuid.New().String()
	original, err := service.Approve(ctx, employee, approvalKey, review)
	check(t, err)
	number, job := pending(t, control, employee, review, approvalKey)
	if original != (estimates.Confirmation{Number: number, AmountMinor: 72500}) {
		t.Fatalf("first confirmation = %+v", original)
	}

	manager := estimates.Employee{TenantID: employee.TenantID, ID: uuid.New().String()}
	key := uuid.New().String()
	change := estimates.Revision{EstimateID: review.EstimateID, Revision: 3, AmountMinor: 61000}
	target := estimates.Revocation{EstimateID: review.EstimateID, EmployeeID: employee.ID}
	refuseRevision := func(who estimates.Employee, attempt string, input estimates.Revision, want error) {
		t.Helper()
		got, err := service.Revise(ctx, who, attempt, input)
		if !errors.Is(err, want) || got != (command.Result[estimates.Revision]{}) {
			t.Fatalf("revision = %+v, %v, want %v", got, err, want)
		}
	}
	refuseRevocation := func(who estimates.Employee, input estimates.Revocation, want error) {
		t.Helper()
		got, err := service.Revoke(ctx, who, key, input)
		if !errors.Is(err, want) || got != (command.Result[estimates.Revocation]{}) {
			t.Fatalf("revocation = %+v, %v, want %v", got, err, want)
		}
	}

	for _, who := range []estimates.Employee{employee, manager} {
		refuseRevision(who, key, change, command.ErrDenied)
		refuseRevocation(who, target, command.ErrDenied)
	}
	_, err = control.Exec(ctx, `INSERT INTO app.estimate_access(tenant_id,estimate_id,employee_id,can_manage)
  VALUES($1,$2,$3,true)`, manager.TenantID, review.EstimateID, manager.ID)
	check(t, err)
	for _, invalid := range []estimates.Revision{
		{EstimateID: review.EstimateID, Revision: 3, AmountMinor: -1},
		{EstimateID: review.EstimateID, Revision: math.MaxInt64},
	} {
		refuseRevision(manager, key, invalid, command.ErrInvalid)
	}
	stale := change
	stale.Revision = 2
	refuseRevision(manager, key, stale, estimates.ErrRevision)
	revised, err := service.Revise(ctx, manager, key, change)
	check(t, err)
	if revised.Replayed() || revised.Status() != http.StatusCreated ||
		revised.Body() != (estimates.Revision{EstimateID: review.EstimateID, Revision: 4, AmountMinor: 61000}) {
		t.Fatalf("revision = %+v", revised)
	}
	card, err := service.Current(ctx, employee, review.EstimateID)
	check(t, err)
	if card != (estimates.Card{EstimateID: review.EstimateID, Revision: 4, AmountMinor: 61000}) {
		t.Fatalf("updated card = %+v", card)
	}
	old := original
	old.Replayed = true
	if got, err := service.Approve(ctx, employee, approvalKey, review); err != nil || got != old {
		t.Fatalf("old approval = %+v, %v", got, err)
	}
	changed := change
	changed.AmountMinor = 62000
	refuseRevision(manager, key, changed, idempotency.ErrMismatch)
	refuseRevision(manager, uuid.New().String(), changed, estimates.ErrRevision)
	next, err := service.Revise(ctx, manager, uuid.New().String(), estimates.Revision{EstimateID: review.EstimateID, Revision: 4})
	check(t, err)
	if next.Replayed() || next.Body().Revision != 5 || next.Body().AmountMinor != 0 {
		t.Fatalf("zero amount = %+v", next)
	}
	replay, err := service.Revise(ctx, manager, key, change)
	check(t, err)
	if !replay.Replayed() || replay.Status() != revised.Status() || replay.Body() != revised.Body() {
		t.Fatalf("recovered revision = %+v", replay)
	}
	card, err = service.Current(ctx, employee, review.EstimateID)
	check(t, err)
	if card != (estimates.Card{EstimateID: review.EstimateID, Revision: 5}) {
		t.Fatalf("current after replay = %+v", card)
	}

	revoke, err := service.Revoke(ctx, manager, key, target)
	check(t, err)
	if revoke.Replayed() || revoke.Status() != http.StatusOK || revoke.Body() != target {
		t.Fatalf("revocation = %+v", revoke)
	}
	for _, input := range []estimates.Review{review, {EstimateID: review.EstimateID, Revision: 5}} {
		if got, err := service.Approve(ctx, employee, approvalKey, input); !errors.Is(err, command.ErrDenied) || got != (estimates.Confirmation{}) {
			t.Fatalf("revoked approval = %+v, %v", got, err)
		}
	}
	if got, err := service.Current(ctx, employee, review.EstimateID); !errors.Is(err, command.ErrDenied) || got != (estimates.Card{}) {
		t.Fatalf("revoked read = %+v, %v", got, err)
	}
	other := estimates.Revocation{EstimateID: review.EstimateID, EmployeeID: uuid.New().String()}
	refuseRevocation(manager, other, idempotency.ErrMismatch)
	_, err = control.Exec(ctx, `INSERT INTO app.estimate_access(tenant_id,estimate_id,employee_id,can_approve)
  VALUES($1,$2,$3,true)`, employee.TenantID, review.EstimateID, employee.ID)
	check(t, err)
	recovered, err := service.Revoke(ctx, manager, key, target)
	check(t, err)
	if !recovered.Replayed() || recovered.Status() != revoke.Status() || recovered.Body() != target {
		t.Fatalf("recovered revocation = %+v", recovered)
	}
	if got, err := service.Approve(ctx, employee, approvalKey, review); err != nil || got != old {
		t.Fatalf("lost regrant = %+v, %v", got, err)
	}
	if n, j := pending(t, control, employee, review, approvalKey); n != number || j != job {
		t.Fatal("management replaced the approval or notice")
	}

	alternate := uuid.New().String()
	_, err = control.Exec(ctx, `WITH created AS (
  INSERT INTO app.estimates(tenant_id,id,revision,amount_minor) VALUES($1,$2,3,750)
  RETURNING tenant_id,id)
  INSERT INTO app.estimate_access(tenant_id,estimate_id,employee_id,can_manage)
  SELECT tenant_id,id,$3,true FROM created`, manager.TenantID, alternate, manager.ID)
	check(t, err)
	setManager := func(enabled bool) {
		t.Helper()
		_, err := control.Exec(ctx, `UPDATE app.estimate_access SET can_manage=$4
   WHERE tenant_id=$1 AND estimate_id=$2 AND employee_id=$3`, manager.TenantID, review.EstimateID, manager.ID, enabled)
		check(t, err)
	}
	setManager(false)
	refuseRevision(manager, key, change, command.ErrDenied)
	refuseRevocation(manager, target, command.ErrDenied)
	changed.EstimateID = alternate
	other.EstimateID = alternate
	refuseRevision(manager, key, changed, command.ErrDenied)
	refuseRevocation(manager, other, command.ErrDenied)
	setManager(true)
	tag, err := control.Exec(ctx, `UPDATE app.request_receipt SET comparison_version=99
  WHERE tenant_id=$1 AND principal_id=$2 AND idempotency_key=$3
   AND operation IN ('estimates.revise','estimates.revoke') AND comparison_version=1 AND response_version=1`,
		manager.TenantID, manager.ID, key)
	check(t, err)
	if tag.RowsAffected() != 2 {
		t.Fatalf("receipts in separate action scopes = %d", tag.RowsAffected())
	}
	refuseRevision(manager, key, change, idempotency.ErrUnresolved)
	refuseRevocation(manager, target, idempotency.ErrUnresolved)
}
