package idempotency_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

func TestScopeValidForReceipt(t *testing.T) {
	base := idempotency.Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Operation:   "invitations.create",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	if !base.ValidForReceipt() {
		t.Fatal("canonical receipt scope rejected")
	}

	for _, tc := range []struct {
		name   string
		mutate func(*idempotency.Scope)
	}{
		{"invalid_operation", func(s *idempotency.Scope) { s.Operation = "BadOp" }},
		{"empty_operation", func(s *idempotency.Scope) { s.Operation = "" }},
		{"invalid_tenant", func(s *idempotency.Scope) { s.TenantID = "tenant-1" }},
		{"nil_tenant", func(s *idempotency.Scope) { s.TenantID = "00000000-0000-0000-0000-000000000000" }},
		{"uppercase_tenant", func(s *idempotency.Scope) { s.TenantID = "10000000-0000-4000-8000-00000000000A" }},
		{"invalid_principal", func(s *idempotency.Scope) { s.PrincipalID = "principal-1" }},
		{"nil_principal", func(s *idempotency.Scope) { s.PrincipalID = "00000000-0000-0000-0000-000000000000" }},
		{"history_key", func(s *idempotency.Scope) { s.Key = "office-7/change-12" }},
		{"nil_key", func(s *idempotency.Scope) { s.Key = "00000000-0000-0000-0000-000000000000" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.mutate(&s)
			if s.ValidForReceipt() {
				t.Fatalf("invalid receipt scope accepted: %+v", s)
			}
		})
	}

	history := base
	history.Key = "office-7/change-12"
	if history.Ref() == "" {
		t.Fatal("history key must support correlation without qualifying for standard receipts")
	}
}

func TestScopeRef(t *testing.T) {
	base := idempotency.Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Operation:   "invitations.create",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	ref := base.Ref()
	if len(ref) != 16 || ref != base.Ref() {
		t.Fatalf("invalid deterministic ref %q", ref)
	}
	for _, b := range []byte(ref) {
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			t.Fatalf("non-hex character in ref %q", ref)
		}
	}
	for _, secret := range []string{base.TenantID, base.PrincipalID, base.Operation, base.Key, base.Key[:8]} {
		if strings.Contains(ref, secret) {
			t.Fatalf("ref %q leaked scope component %q", ref, secret)
		}
	}
	for _, other := range []idempotency.Scope{
		{TenantID: "10000000-0000-4000-8000-000000000002", PrincipalID: base.PrincipalID, Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: "20000000-0000-4000-8000-000000000002", Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: "invitations.get", Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: base.Operation, Key: "30000000-0000-4000-8000-000000000002"},
	} {
		if other.Ref() == "" || other.Ref() == ref {
			t.Fatalf("distinct scope %+v collided with %q", other, ref)
		}
	}
	for _, invalid := range []idempotency.Scope{
		{},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: base.Operation},
		{TenantID: "a|b", PrincipalID: base.PrincipalID, Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: "op\x00x", Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: "user\rx", Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: base.Operation, Key: "key\nx"},
	} {
		if got := invalid.Ref(); got != "" {
			t.Fatalf("invalid scope %+v produced %q", invalid, got)
		}
	}
}

func TestReceiptDBFunctionsRejectNilTarget(t *testing.T) {
	ctx := t.Context()
	scope := idempotency.Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Operation:   "invitations.create",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	if err := idempotency.CheckLookupAccess(ctx, nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckLookupAccess(nil) = %v, want postgres.ErrTarget", err)
	}
	if err := idempotency.CheckSaveSchema(ctx, nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckSaveSchema(nil) = %v, want postgres.ErrTarget", err)
	}
	for _, tc := range []struct {
		name string
		db   idempotency.RowQuerier
	}{
		{"untyped_nil", nil},
		{"nil_pool", (*pgxpool.Pool)(nil)},
		{"nil_pool_conn", (*pgxpool.Conn)(nil)},
		{"nil_pool_tx", (*pgxpool.Tx)(nil)},
		{"nil_conn", (*pgx.Conn)(nil)},
	} {
		t.Run("lookup_"+tc.name, func(t *testing.T) {
			if got, err := idempotency.Lookup(ctx, tc.db, scope); !errors.Is(err, postgres.ErrTarget) || got.HTTPStatus != 0 || got.Response != nil {
				t.Fatalf("Lookup(%s) = (%+v, %v), want postgres.ErrTarget", tc.name, got, err)
			}
		})
	}
	for _, tc := range []struct {
		name string
		tx   pgx.Tx
	}{
		{"untyped_nil", nil},
		{"nil_pool_tx", (*pgxpool.Tx)(nil)},
	} {
		t.Run("save_"+tc.name, func(t *testing.T) {
			if got, err := idempotency.SaveTx(ctx, tc.tx, scope, idempotency.Receipt{HTTPStatus: 201}); !errors.Is(err, postgres.ErrTarget) || got.Inserted || got.Receipt.HTTPStatus != 0 {
				t.Fatalf("SaveTx(%s) = (%+v, %v), want postgres.ErrTarget", tc.name, got, err)
			}
		})
	}

	refused := errors.New("connection refused")
	cfg, err := pgxpool.ParseConfig("postgres://receipt_app@127.0.0.1:1/receipts")
	if err != nil {
		t.Fatal(err)
	}
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return refused }
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := idempotency.CheckLookupAccess(ctx, pool); !errors.Is(err, refused) || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckLookupAccess(non-nil pool) = %v, want %v", err, refused)
	}
	if err := idempotency.CheckSaveSchema(ctx, pool); !errors.Is(err, refused) || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckSaveSchema(non-nil pool) = %v, want %v", err, refused)
	}
	if _, err := idempotency.Lookup(ctx, pool, scope); !errors.Is(err, refused) || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Lookup(non-nil pool) = %v, want %v", err, refused)
	}
}
