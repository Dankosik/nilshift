package inbox_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

func TestRedriveAccessDiagnostics(t *testing.T) {
	checkAccessDiagnostic(t, "redrive_access", inbox.CheckRedriveAccess)
}

func TestOrderedAccessDiagnostics(t *testing.T) {
	decode := func(d inbox.Delivery) (event.Identity, struct{}, error) {
		id, err := event.Parse(d.Message)
		return id, struct{}{}, err
	}
	effect := func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, struct{}) error { return nil }
	h := inbox.HandleOrdered(decode, effect)
	checkAccessDiagnostic(t, "ordered_access", h.CheckOrderedAccess)
}

func checkAccessDiagnostic(t *testing.T, phase string, checkAccess func(context.Context, *pgxpool.Pool) error) {
	t.Helper()
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, "postgres://localhost/unused")
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	wantErr := pool.QueryRow(ctx, "SELECT true").Scan(new(bool))
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	if err := checkAccess(ctx, pool); !errors.Is(err, wantErr) {
		t.Fatalf("%s error = %v, want %v", phase, err, wantErr)
	}
	var record struct {
		Message string `json:"msg"`
		Phase   string `json:"phase"`
	}
	if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record.Message != "inbox_database" || record.Phase != phase {
		t.Fatalf("%s diagnostic = %+v", phase, record)
	}
}
