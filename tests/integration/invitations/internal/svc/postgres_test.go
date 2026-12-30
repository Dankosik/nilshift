package svc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/tests/integration/invitations/internal/svc"
)

type trace struct {
	attempts, queries int
}

func (tr *trace) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	tr.attempts++
	return ctx
}

func (*trace) TraceAcquireEnd(context.Context, *pgxpool.Pool, pgxpool.TraceAcquireEndData) {}

func (tr *trace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	tr.queries++
	return ctx
}

func (*trace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestCreateRequiresCommitAndResponseTimeBeforeAcquire(t *testing.T) {
	var tr trace
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/invitations")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Tracer = &tr
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	invitations := svc.Invitations{DB: pool}
	actor := svc.Actor{TenantID: "10000000-0000-4000-8000-000000000001", PrincipalID: "20000000-0000-4000-8000-000000000001"}
	if _, err := invitations.Get(t.Context(), actor, "bad"); !errors.Is(err, svc.ErrNotFound) || tr.attempts != 0 {
		t.Fatalf("malformed ID returned %v with %d acquisition attempts", err, tr.attempts)
	}
	if _, err := invitations.Authorize(t.Context(), actor.TenantID, svc.Subject{}, svc.GetInvitation); !errors.Is(err, svc.ErrForbidden) || tr.attempts != 0 {
		t.Fatalf("missing subject returned %v with %d acquisition attempts", err, tr.attempts)
	}
	if _, _, err := invitations.Create(t.Context(), actor, "30000000-0000-4000-8000-000000000001", svc.Invite{Email: "invalid address@example.test"}); !errors.Is(err, svc.ErrInvalidEmail) || tr.attempts != 0 {
		t.Fatalf("malformed recipient returned %v with %d acquisition attempts", err, tr.attempts)
	}
	if _, _, err := invitations.Create(t.Context(), actor, "30000000-0000-4000-8000-000000000001", svc.Invite{Email: "alex@outside.test"}); !errors.Is(err, svc.ErrForbidden) || tr.attempts != 0 {
		t.Fatalf("forbidden recipient returned %v with %d acquisition attempts", err, tr.attempts)
	}
	short, cancel := context.WithTimeout(t.Context(), 590*time.Millisecond)
	defer cancel()
	got, _, err := invitations.Create(short, actor, "30000000-0000-4000-8000-000000000001", svc.Invite{Email: "alex@example.test"})
	if !errors.Is(err, context.DeadlineExceeded) || got != (svc.Created{}) || tr.attempts != 0 || tr.queries != 0 {
		t.Fatalf("short write returned %+v, %v with %d acquisition attempts and %d queries", got, err, tr.attempts, tr.queries)
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if _, err := pool.Acquire(canceled); !errors.Is(err, context.Canceled) || tr.attempts != 1 {
		t.Fatal("positive control missed a canceled acquisition")
	}
}

func TestMissingScopeRefusesBothOperations(t *testing.T) {
	var invitations svc.Invitations
	const id = "30000000-0000-4000-8000-000000000001"
	for _, actor := range []svc.Actor{{}, {TenantID: "one"}, {PrincipalID: "alex"}} {
		if got, _, err := invitations.Create(t.Context(), actor, id, svc.Invite{Email: "alex@example.test"}); !errors.Is(err, svc.ErrForbidden) || got != (svc.Created{}) {
			t.Fatalf("create returned %+v, %v with missing scope", got, err)
		}
		if got, err := invitations.Get(t.Context(), actor, id); !errors.Is(err, svc.ErrForbidden) || got != (svc.Invitation{}) {
			t.Fatalf("get returned %+v, %v with missing scope", got, err)
		}
	}
}
