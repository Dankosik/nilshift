package inbox_test

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/inbox"
)

func TestRedriveAccessDiagnostics(t *testing.T) {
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

	if err := inbox.CheckRedriveAccess(ctx, pool); !errors.Is(err, wantErr) {
		t.Fatalf("redrive_access error = %v, want %v", err, wantErr)
	}
	var record struct {
		Message string `json:"msg"`
		Phase   string `json:"phase"`
	}
	if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record.Message != "inbox_database" || record.Phase != "redrive_access" {
		t.Fatalf("redrive_access diagnostic = %+v", record)
	}
}
