//go:build integration

package halls_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.org/halls/halls"
	"example.org/halls/internal/platform/idempotency"
	"example.org/halls/internal/platform/idempotency/command"
	"example.org/halls/internal/platform/postgres"
	"example.org/halls/internal/platform/postgres/postgrestest"
	"example.org/halls/internal/platform/service/strict"
)

type decision struct {
	Editor halls.Editor
	Key    string
	Input  halls.Rename
	Other  string
	First  halls.Confirmation
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, path string, target any) {
	t.Helper()
	data, err := os.ReadFile(path)
	check(t, err)
	check(t, json.Unmarshal(data, target))
}

func open(t *testing.T) (halls.Service, postgres.Checks, *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var cfg postgres.Config
	read(t, "app.json", &cfg)
	cfg.MaxConns = 1
	app, err := postgres.NewPool(ctx, "halls", cfg)
	check(t, err)
	t.Cleanup(app.Close)
	service, checks, err := halls.Open(ctx, app)
	check(t, err)
	read(t, "migrator.json", &cfg)
	cfg.MaxConns = 1
	control, err := postgres.NewMigrationPool(ctx, "halls", cfg)
	check(t, err)
	t.Cleanup(control.Close)
	conn, err := control.Acquire(ctx)
	check(t, err)
	t.Cleanup(conn.Release)
	return service, checks, conn.Conn()
}

func TestEditor(t *testing.T) {
	service, _, control := open(t)
	ctx := t.Context()
	d := decision{
		Editor: halls.Editor{TenantID: uuid.New().String(), AccountID: uuid.New().String()},
		Key:    uuid.New().String(),
		Input:  halls.Rename{HallID: uuid.New().String(), ExpectedRevision: 4, Name: "Atrium"},
		Other:  uuid.New().String(),
	}
	_, err := control.Exec(ctx, `INSERT INTO app.hall (tenant_id, id, revision, name)
		VALUES ($1, $2, 4, 'North'), ($1, $3, 4, 'South')`, d.Editor.TenantID, d.Input.HallID, d.Other)
	check(t, err)
	_, err = control.Exec(ctx, `INSERT INTO app.hall_editor (tenant_id, hall_id, account_id)
		VALUES ($1, $2, $3), ($1, $4, $3)`, d.Editor.TenantID, d.Input.HallID, d.Editor.AccountID, d.Other)
	check(t, err)
	for _, query := range []string{
		"INSERT INTO app.hall_editor (tenant_id,hall_id,account_id) VALUES ($1,$2,$3)",
		"UPDATE app.hall_editor SET account_id=$3 WHERE tenant_id=$1 AND hall_id=$2",
	} {
		_, err := service.DB.Pool.Exec(ctx, query, d.Editor.TenantID, d.Input.HallID, uuid.New().String())
		if !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("application could assign access or failed for another reason: %v", err)
		}
	}
	check(t, postgrestest.ConcurrentLockingReads(ctx, control, pgx.Identifier{"app", "hall_editor"}, 1,
		func(ctx context.Context, _ int) error {
			first, outcome, err := service.Rename(ctx, d.Editor, d.Key, d.Input)
			if err != nil {
				return err
			}
			if !strict.ValidUUID(first.ChangeID) || first.Revision != 5 || outcome != idempotency.OutcomeCreated {
				return errors.New("missing initial rename")
			}
			d.First = first
			return nil
		}))
	second, outcome, err := service.Rename(ctx, d.Editor, uuid.New().String(),
		halls.Rename{HallID: d.Input.HallID, ExpectedRevision: 5, Name: "Gallery"})
	check(t, err)
	if !strict.ValidUUID(second.ChangeID) || second.ChangeID == d.First.ChangeID ||
		second.Revision != 6 || outcome != idempotency.OutcomeCreated {
		t.Fatalf("second rename returned %+v, %q", second, outcome)
	}
	d.recoverFirst(t, service)
	d.refuse(t, service, d.Editor, uuid.New().String(), d.Input, halls.ErrStale)
	d.refuse(t, service, d.Editor, d.Key, halls.Rename{HallID: d.Other, ExpectedRevision: 4, Name: "Atrium"}, idempotency.ErrMismatch)
	d.refuse(t, service, d.Editor, d.Key, halls.Rename{HallID: d.Input.HallID, ExpectedRevision: 4, Name: "West"}, idempotency.ErrMismatch)
	d.refuse(t, service, halls.Editor{TenantID: uuid.New().String(), AccountID: d.Editor.AccountID}, d.Key, d.Input, command.ErrDenied)
	d.refuse(t, service, halls.Editor{TenantID: d.Editor.TenantID, AccountID: uuid.New().String()}, d.Key, d.Input, command.ErrDenied)
	d.assertStored(t, control)
	data, err := json.Marshal(d)
	check(t, err)
	check(t, os.WriteFile("decision.json", data, 0o600))
}

func (d decision) recoverFirst(t *testing.T, service halls.Service) {
	t.Helper()
	got, outcome, err := service.Rename(t.Context(), d.Editor, d.Key, d.Input)
	if err != nil || got != d.First || outcome != idempotency.OutcomeReplayed {
		t.Fatalf("recovered %+v, %q, %v, want %+v", got, outcome, err, d.First)
	}
}

func TestDenied(t *testing.T) {
	service, _, control := open(t)
	var d decision
	read(t, "decision.json", &d)
	d.refuse(t, service, d.Editor, d.Key, d.Input, command.ErrDenied)
	switched := d.Input
	switched.HallID = d.Other
	d.refuse(t, service, d.Editor, d.Key, switched, command.ErrDenied)
	d.assertStored(t, control)
}

func (d decision) refuse(t *testing.T, service halls.Service, actor halls.Editor, key string, input halls.Rename, want error) {
	t.Helper()
	got, outcome, err := service.Rename(t.Context(), actor, key, input)
	if !errors.Is(err, want) || got != (halls.Confirmation{}) || outcome != "" {
		t.Fatalf("rename returned %+v, %q, %v, want no confirmation and %v", got, outcome, err, want)
	}
}

func (d decision) assertStored(t *testing.T, control *pgx.Conn) {
	t.Helper()
	var ok bool
	check(t, control.QueryRow(t.Context(), `SELECT name='Gallery' AND revision=6
		AND (SELECT count(*) FROM app.request_receipt)=2
		AND EXISTS (SELECT FROM app.request_receipt WHERE tenant_id=$1 AND principal_id=$3
			AND operation='halls.rename' AND idempotency_key=$4 AND http_status=200
			AND comparison_version=1 AND response_version=1
			AND intent->>'name'='Atrium' AND intent->>'expected_revision'='4'
			AND intent->>'hall_id'=$2::uuid::text AND response->>'hall_id'=$2::uuid::text
			AND response->>'revision'='5' AND response->>'change_id'=$5)
		FROM app.hall WHERE tenant_id=$1 AND id=$2`,
		d.Editor.TenantID, d.Input.HallID, d.Editor.AccountID, d.Key, d.First.ChangeID).Scan(&ok))
	if !ok {
		t.Fatal("expected current revision 6, two receipts and the original decision at revision 5")
	}
}
