package inbox_test

import (
	"encoding/json/v2"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestAccessDiagnostics(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.ClosedPool(t)
	wantErr := pool.QueryRow(ctx, "SELECT true").Scan(new(bool))

	for _, tc := range []struct {
		name  string
		phase string
		check func(*pgxpool.Pool) error
	}{
		{"inbox", "inbox_access", func(p *pgxpool.Pool) error { return inbox.CheckInboxAccess(ctx, p) }},
		{"redrive", "redrive_access", func(p *pgxpool.Pool) error { return inbox.CheckRedriveAccess(ctx, p) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := oteltest.CaptureLogs(t)
			if err := tc.check(pool); !errors.Is(err, wantErr) {
				t.Fatalf("%s error = %v, want %v", tc.phase, err, wantErr)
			}
			var record struct {
				Message string `json:"msg"`
				Phase   string `json:"phase"`
			}
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if record.Message != "inbox_database" || record.Phase != tc.phase {
				t.Fatalf("%s diagnostic = %+v", tc.phase, record)
			}
		})
	}
}
