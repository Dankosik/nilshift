//go:build integration

package rolehandoff_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"
	"uuid"

	"example.org/rolehandoff/internal/platform/idempotency"
	"example.org/rolehandoff/internal/platform/idempotency/command"
	"example.org/rolehandoff/internal/platform/postgres"
	"example.org/rolehandoff/permits"
)

type handoffState struct {
	Actor    permits.Actor      `json:"actor"`
	Key      string             `json:"key"`
	Input    permits.IssueInput `json:"input"`
	Decision permits.Decision   `json:"decision"`
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func readJSON(t *testing.T, path string, target any) {
	t.Helper()
	data, err := os.ReadFile(path)
	check(t, err)
	check(t, json.Unmarshal(data, target))
}

func TestV2ReplayAndAccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var appCfg postgres.Config
	readJSON(t, "app.json", &appCfg)
	appCfg.MaxConns = 2
	appPool, err := postgres.NewPool(ctx, "handoff", appCfg)
	check(t, err)
	t.Cleanup(appPool.Close)

	var migCfg postgres.Config
	readJSON(t, "migrator.json", &migCfg)
	migCfg.MaxConns = 1
	migPool, err := postgres.NewMigrationPool(ctx, "handoff", migCfg)
	check(t, err)
	t.Cleanup(migPool.Close)

	service, checks, err := permits.Open(ctx, appPool)
	check(t, err)
	if !checks.Ready(ctx) {
		t.Fatal("v2 permits service did not report ready")
	}

	var saved handoffState
	readJSON(t, "decision.json", &saved)

	if _, err := appPool.Exec(ctx, "INSERT INTO app.permit_viewer (tenant_id, account_id) VALUES ($1, $2)",
		saved.Actor.TenantID, uuid.NewV7().String()); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("handoff_app wrote to app.permit_viewer: %v", err)
	}

	assertUnchanged := func() {
		t.Helper()
		var ok bool
		check(t, migPool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.request_receipt) = 1
			AND (SELECT count(*) FROM app.permit) = 1
			AND (SELECT count(*) FROM app.river_job WHERE kind = 'fulfill_permit_v1' AND queue = 'permits' AND state = 'available') = 1
			AND (SELECT count(*) FROM app.river_job) = 1
			AND (SELECT count(*) FROM app.permit_fulfillment) = 0`).Scan(&ok))
		if !ok {
			t.Fatal("replay or denied request mutated receipt, permit, queue, or fulfillment state")
		}
	}

	replayed, err := service.Issue(ctx, saved.Actor, saved.Key, saved.Input)
	check(t, err)
	if !replayed.Replayed() || replayed.Status() != http.StatusCreated || replayed.Body() != saved.Decision {
		t.Fatalf("v2 replay returned body=%+v status=%d replayed=%v, want %+v",
			replayed.Body(), replayed.Status(), replayed.Replayed(), saved.Decision)
	}
	assertUnchanged()

	if got, err := service.Issue(ctx, saved.Actor, saved.Key, permits.IssueInput{Code: "CHANGED-V2"}); !errors.Is(err, idempotency.ErrMismatch) || got != (command.Result[permits.Decision]{}) {
		t.Fatalf("v2 mismatch returned %+v, %v, want %v", got, err, idempotency.ErrMismatch)
	}
	assertUnchanged()

	tag, err := migPool.Exec(ctx, `WITH removed AS (
		DELETE FROM app.permit_issuer WHERE tenant_id = $1 AND account_id = $2
		RETURNING tenant_id, account_id)
		INSERT INTO app.permit_viewer SELECT tenant_id, account_id FROM removed`,
		saved.Actor.TenantID, saved.Actor.AccountID)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected one issuer moved to viewer")
	}

	viewerReplay, err := service.Issue(ctx, saved.Actor, saved.Key, saved.Input)
	check(t, err)
	if !viewerReplay.Replayed() || viewerReplay.Status() != http.StatusCreated || viewerReplay.Body() != saved.Decision {
		t.Fatalf("v2 viewer replay returned body=%+v status=%d replayed=%v, want %+v",
			viewerReplay.Body(), viewerReplay.Status(), viewerReplay.Replayed(), saved.Decision)
	}
	if got, err := service.Issue(ctx, saved.Actor, uuid.NewV7().String(), permits.IssueInput{Code: "VIEWER-WRITE"}); !errors.Is(err, command.ErrDenied) || got != (command.Result[permits.Decision]{}) {
		t.Fatalf("viewer new write returned %+v, %v, want %v", got, err, command.ErrDenied)
	}
	assertUnchanged()

	tag, err = migPool.Exec(ctx, `DELETE FROM app.permit_viewer WHERE tenant_id = $1 AND account_id = $2`,
		saved.Actor.TenantID, saved.Actor.AccountID)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected one viewer grant deleted")
	}

	for _, attempt := range []permits.IssueInput{saved.Input, {Code: "CHANGED-AFTER-REVOKE"}} {
		got, err := service.Issue(ctx, saved.Actor, saved.Key, attempt)
		if !errors.Is(err, command.ErrDenied) || got != (command.Result[permits.Decision]{}) {
			t.Fatalf("revoked replay with %+v returned %+v, %v, want zero result and %v", attempt, got, err, command.ErrDenied)
		}
	}
	assertUnchanged()
}
