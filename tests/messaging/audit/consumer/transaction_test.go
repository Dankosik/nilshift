//go:build integration

package consumer_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	consumer "example.com/backend/examples/audit"
	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
)

func TestAuditCanceledBeforeCommit(t *testing.T) {
	_, pool, admin := database(t)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	d := delivery(t, 1)
	var pid uint32
	err := inbox.Transact(call, pool, func(tx pgx.Tx) error {
		pid = tx.Conn().PgConn().PID()
		if err := consumer.Handler(logical).ApplyTx(call, tx, d); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, postgres.ErrCommitAborted) || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("unexpected cancellation outcome %v", err)
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox) AND NOT EXISTS(SELECT FROM app.audit_entry)`)
	var next uint32
	check(t, pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&next))
	if pid != next {
		t.Fatal("cancellation lost the active session")
	}
	check(t, inbox.Process(ctx, pool, d, consumer.Handler(logical)))
	expectSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.audit_entry)`)
}

func TestUncertainHandlerCannotConfirmQuarantine(t *testing.T) {
	_, pool, admin := database(t)
	ctx := t.Context()
	d := delivery(t, 1)
	d.Final = true
	handler := inbox.Handle(logical, drafted.Contract.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
		return errors.Join(inbox.ErrUncertain, inbox.ErrQuarantined)
	})
	err := inbox.Process(ctx, pool, d, handler)
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox) AND NOT EXISTS(SELECT FROM app.inbox_quarantine)`)
	if !errors.Is(err, inbox.ErrUncertain) || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("uncommitted delivery = %v, want only uncertainty", err)
	}
	check(t, inbox.Process(ctx, pool, d, consumer.Handler(logical)))
	expectSQL(t, admin, `SELECT count(*)=1 FROM app.audit_entry`)
}

func TestAuditCommitRejection(t *testing.T) {
	_, pool, admin := database(t)
	ctx := t.Context()
	_, err := admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE=current_setting('test.sqlstate');
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (current_setting('test.sqlstate', true) <> '') EXECUTE FUNCTION app.reject_commit()`)
	check(t, err)
	d := delivery(t, 1)
	for _, tc := range []struct {
		name      string
		code      string
		uncertain bool
		final     bool
	}{
		{name: "serialization_failure", code: pgerrcode.SerializationFailure},
		{name: "deadlock", code: pgerrcode.DeadlockDetected},
		{name: "statement_unknown", code: pgerrcode.StatementCompletionUnknown, uncertain: true},
		{name: "transaction_unknown", code: pgerrcode.TransactionResolutionUnknown, uncertain: true},
		{name: "final_attempt_unknown", code: pgerrcode.TransactionResolutionUnknown, uncertain: true, final: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempt := d
			attempt.Final = tc.final
			calls := 0
			err := inbox.Process(ctx, pool, attempt, inbox.Handle(logical, drafted.Contract.Decode, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
				calls++
				if _, err := tx.Exec(ctx, "SELECT set_config('test.sqlstate', $1, true)", tc.code); err != nil {
					return err
				}
				return consumer.Record(ctx, tx, d, id, fact)
			}))
			pg, ok := errors.AsType[*pgconn.PgError](err)
			if calls != 1 || errors.Is(err, inbox.ErrUncertain) != tc.uncertain || errors.Is(err, postgres.ErrCommitAborted) == tc.uncertain ||
				!ok || pg.Code != tc.code {
				t.Fatalf("called %d times, commit error %v", calls, err)
			}
			expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox)
				AND NOT EXISTS(SELECT FROM app.audit_entry)
				AND NOT EXISTS(SELECT FROM app.inbox_quarantine)`)
		})
	}
	check(t, inbox.Process(ctx, pool, d, consumer.Handler(logical)))
	expectSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.audit_entry)`)
}
