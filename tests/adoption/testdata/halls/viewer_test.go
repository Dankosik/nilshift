//go:build integration

package halls_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"example.org/halls/halls"
	"example.org/halls/internal/platform/idempotency"
	"example.org/halls/internal/platform/idempotency/command"
	"example.org/halls/internal/platform/postgres"
)

func TestViewer(t *testing.T) {
	service, checks, control := open(t)
	var d decision
	read(t, "decision.json", &d)
	d.recoverFirst(t, service)
	d.refuse(t, service, d.Editor, uuid.New().String(),
		halls.Rename{HallID: d.Input.HallID, ExpectedRevision: 6, Name: "West"}, command.ErrDenied)
	d.assertStored(t, control)

	for _, change := range []struct{ damage, repair string }{
		{
			`response=jsonb_set(response, '{hall_id}', (SELECT to_jsonb(hall_id)
				FROM app.hall_editor WHERE tenant_id=$1 AND account_id=$2))`,
			"response=jsonb_set(response, '{hall_id}', intent->'hall_id')",
		},
		{"response=jsonb_set(response, '{revision}', '6')", "response=jsonb_set(response, '{revision}', '5')"},
		{"response_version=2", "response_version=1"},
		{"comparison_version=2", "comparison_version=1"},
		{"http_status=201", "http_status=200"},
	} {
		set := func(update string) {
			t.Helper()
			tag, err := control.Exec(t.Context(), `UPDATE app.request_receipt SET `+update+`
				WHERE tenant_id=$1 AND principal_id=$2 AND operation='halls.rename' AND idempotency_key=$3`,
				d.Editor.TenantID, d.Editor.AccountID, d.Key)
			check(t, err)
			if tag.RowsAffected() != 1 {
				t.Fatal("expected to change just the first receipt")
			}
		}
		set(change.damage)
		d.refuse(t, service, d.Editor, d.Key, d.Input, idempotency.ErrUnresolved)
		set(change.repair)
		d.recoverFirst(t, service)
	}

	for _, privilege := range []string{"SELECT ON app.hall_viewer", "UPDATE (lock_anchor) ON app.hall_editor", "INSERT ON app.request_receipt"} {
		_, err := control.Exec(t.Context(), "REVOKE "+privilege+" FROM halls_app")
		check(t, err)
		if checks.Ready(t.Context()) {
			t.Fatalf("ready without %s", privilege)
		}
		requireStartupDenied(t, privilege)
		_, err = control.Exec(t.Context(), "GRANT "+privilege+" TO halls_app")
		check(t, err)
		if !checks.Ready(t.Context()) {
			t.Fatalf("restoring %s did not restore readiness", privilege)
		}
	}
	d.recoverFirst(t, service)
	d.assertStored(t, control)
}

func requireStartupDenied(t *testing.T, missing string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var cfg postgres.Config
	read(t, "app.json", &cfg)
	cold, err := postgres.NewPool(ctx, "halls", cfg)
	check(t, err)
	defer cold.Close()
	failed, _, err := halls.Open(ctx, cold)
	if !errors.Is(err, postgres.ErrTarget) || failed.DB.Pool != nil {
		t.Fatalf("startup without %s yielded a service or an unexpected error: %v", missing, err)
	}
}
