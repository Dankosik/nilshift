package exportjob_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func TestAttachCommandValidationAndInvalidFilter(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/exports")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: pool})
	profile := exportjob.Profile[filter]{
		Queue: "statements", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: time.Hour,
		Validate: func(f filter) bool { return f.Warehouse != "" },
	}
	authCalled := false
	lockAccess := func(context.Context, pgx.Tx, exportjob.Actor, filter) error {
		authCalled = true
		return nil
	}
	authorizeReplay := func(context.Context, idempotency.RowQuerier, exportjob.Actor, filter) error {
		authCalled = true
		return nil
	}
	valid := exportjob.Command[filter]{
		Profile: profile, Operation: "shipping.statement", Equal: command.EqualValues[filter],
		LockAccess: lockAccess, AuthorizeReplay: authorizeReplay,
	}

	if fn, err := exportjob.AttachCommand(nil, db, valid); fn != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("nil scope: (%v, %v)", fn != nil, err)
	}

	var start exportjob.Start[filter]
	var submit exportjob.Submit[filter]
	var sealed *proc.Scope
	res, err := proc.Assemble(func(life *proc.Scope) error {
		sealed = life
		badQueue := valid
		badQueue.Profile.Queue = "reports.daily"
		for _, tc := range []struct {
			name string
			db   postgres.Operation
			cmd  exportjob.Command[filter]
		}{
			{"missing_lock_access", db, exportjob.Command[filter]{Profile: profile, Operation: valid.Operation, Equal: valid.Equal, AuthorizeReplay: authorizeReplay}},
			{"missing_authorize_replay", db, exportjob.Command[filter]{Profile: profile, Operation: valid.Operation, Equal: valid.Equal, LockAccess: lockAccess}},
			{"invalid_operation", db, exportjob.Command[filter]{Profile: profile, Operation: "BAD", Equal: valid.Equal, LockAccess: lockAccess, AuthorizeReplay: authorizeReplay}},
			{"missing_equal", db, exportjob.Command[filter]{Profile: profile, Operation: valid.Operation, LockAccess: lockAccess, AuthorizeReplay: authorizeReplay}},
			{"invalid_budget", postgres.WriteBudget{}.Operation(postgres.Observer{Pool: pool}), valid},
			{"missing_pool", postgres.DefaultWriteBudget().Operation(postgres.Observer{}), valid},
			{"invalid_queue", db, badQueue},
			{"invalid_profile", db, exportjob.Command[filter]{Operation: valid.Operation, Equal: valid.Equal, LockAccess: lockAccess, AuthorizeReplay: authorizeReplay}},
		} {
			if fn, err := exportjob.AttachCommand(life, tc.db, tc.cmd); fn != nil || !errors.Is(err, proc.ErrRegistration) {
				t.Fatalf("%s: got (%v, %v), want %v", tc.name, fn != nil, err, proc.ErrRegistration)
			}
		}
		if fn, err := exportjob.Attach(life, nil, profile); fn != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("attach nil pool: (%v, %v)", fn != nil, err)
		}
		if fn, err := exportjob.Attach(life, pool, exportjob.Profile[filter]{}); fn != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("attach invalid profile: (%v, %v)", fn != nil, err)
		}
		var attachErr error
		submit, attachErr = exportjob.Attach(life, pool, profile)
		if attachErr != nil || submit == nil {
			t.Fatalf("attach valid: (%v, %v)", submit != nil, attachErr)
		}
		start, attachErr = exportjob.AttachCommand(life, db, valid)
		return attachErr
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Close(t.Context()) })

	if fn, err := exportjob.AttachCommand(sealed, db, valid); fn != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("sealed scope: (%v, %v)", fn != nil, err)
	}
	if fn, err := exportjob.Attach(sealed, pool, profile); fn != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("attach sealed scope: (%v, %v)", fn != nil, err)
	}
	if res.CheckAccess(t.Context()) == nil {
		t.Fatal("unreachable database passed CheckAccess")
	}

	actor := exportjob.Actor{
		TenantID: "019a0000-0000-7000-8000-000000000001",
		UserID:   "019a0000-0000-7000-8000-000000000002",
	}
	const runID = "019a0000-0000-7000-8000-000000000003"
	if err := submit(t.Context(), nil, "bad-id", actor, filter{Warehouse: "north"}); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("submit invalid id = %v, want %v", err, postgres.ErrTarget)
	}
	if err := submit(t.Context(), nil, runID, actor, filter{}); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("submit invalid filter = %v, want %v", err, postgres.ErrTarget)
	}
	id, outcome, err := start(t.Context(), actor, runID, filter{})
	if id != "" || outcome != "" || !errors.Is(err, command.ErrInvalid) || authCalled {
		t.Fatalf("invalid filter = (%q, %q, %v) authCalled=%v, want %v", id, outcome, err, authCalled, command.ErrInvalid)
	}

	var nilRuns *exportjob.Runs[filter]
	if err := nilRuns.VerifyReceipt(t.Context(), pool, actor, runID, func(filter) bool { return true }); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("nil runs VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
	runs, err := exportjob.Open(pool, profile, func(context.Context, pgx.Tx, exportjob.Actor, filter) (exportjob.Access, error) {
		return exportjob.Access{Status: true, Download: true}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runs.VerifyReceipt(t.Context(), nil, actor, runID, func(filter) bool { return true }); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("nil querier VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
	if err := runs.VerifyReceipt(t.Context(), pool, actor, runID, nil); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("nil matcher VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
	if err := runs.VerifyReceipt(t.Context(), pool, actor, "not-a-uuid", func(filter) bool { return true }); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("invalid id VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
	if err := runs.VerifyReceipt(t.Context(), pool, exportjob.Actor{}, runID, func(filter) bool { return true }); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("invalid actor VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
}
