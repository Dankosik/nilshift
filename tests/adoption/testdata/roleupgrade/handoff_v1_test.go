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

	"example.org/rolehandoff/internal/platform/idempotency"
	"example.org/rolehandoff/internal/platform/postgres"
	"example.org/rolehandoff/internal/platform/service/strict"
	"example.org/rolehandoff/permits"
)

type handoffState struct {
	Actor    permits.Actor      `json:"actor"`
	Key      string             `json:"key"`
	Input    permits.IssueInput `json:"input"`
	Decision permits.Decision   `json:"decision,omitzero"`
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

func TestV1CommitAndLeavePending(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var appCfg postgres.Config
	readJSON(t, "app.json", &appCfg)
	appCfg.MaxConns = 2
	appPool, err := postgres.NewPool(ctx, "handoff", appCfg)
	check(t, err)
	t.Cleanup(appPool.Close)

	service, checks, err := permits.Open(ctx, appPool)
	check(t, err)
	if !checks.Ready(ctx) {
		t.Fatal("v1 permits service did not report ready")
	}

	var state handoffState
	readJSON(t, "seed.json", &state)

	created, err := service.Issue(ctx, state.Actor, state.Key, state.Input)
	check(t, err)
	if created.Replayed() || created.Status() != http.StatusCreated || !strict.ValidUUID(created.Body().PermitID) {
		t.Fatalf("unexpected v1 issue result: body=%+v status=%d replayed=%v", created.Body(), created.Status(), created.Replayed())
	}

	replayed, err := service.Issue(ctx, state.Actor, state.Key, state.Input)
	check(t, err)
	if !replayed.Replayed() || replayed.Status() != http.StatusCreated || replayed.Body() != created.Body() {
		t.Fatalf("unexpected v1 replay result: body=%+v status=%d replayed=%v", replayed.Body(), replayed.Status(), replayed.Replayed())
	}

	if _, err := service.Issue(ctx, state.Actor, state.Key, permits.IssueInput{Code: "CHANGED-V1"}); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("v1 mismatch returned %v, want %v", err, idempotency.ErrMismatch)
	}

	state.Decision = created.Body()
	raw, err := json.Marshal(state)
	check(t, err)
	check(t, os.WriteFile("decision.json", raw, 0o600))
}
