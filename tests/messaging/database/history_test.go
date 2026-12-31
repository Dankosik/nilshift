//go:build integration

package database_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestRunHistory(t *testing.T) {
	pg := pgtest.Start(t)
	pg.Prepare(t, "history", "app")
	observer := connect(t, pg.AdminDSN("history"))
	sql(t, observer, `CREATE TABLE app.decisions (request_key text PRIMARY KEY, number int NOT NULL);
		GRANT SELECT, INSERT ON app.decisions TO history_app;
		INSERT INTO app.decisions VALUES ('original',7)`)
	gate := pg.Gate(t, "history_app")
	gate.Config.MaxConns = 1
	startup, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "history", gate.Config)
	check(t, err)
	defer pool.Close()
	check(t, pool.Ping(startup))
	db := postgres.DefaultWriteBudget().Operation(postgres.Observer{Pool: pool})
	scope := idempotency.Scope{TenantID: "office", PrincipalID: "provider|user", Operation: "estimates.approve", Key: "original"}
	const lookupSQL = "SELECT number FROM app.decisions WHERE request_key=$1"
	const insertSQL = "INSERT INTO app.decisions VALUES ($1,$2)"
	lookup := func(ctx context.Context, conn *pgx.Conn) (int, bool, error) {
		var number int
		err := conn.QueryRow(ctx, lookupSQL, scope.Key).Scan(&number)
		return number, err == nil, err
	}
	noWrite := func(context.Context, pgx.Tx) (int, postgres.Decision, error) {
		t.Error("completed lookup reached a write")
		return 0, 0, command.ErrInvalid
	}

	t.Run("lookup_hit", func(t *testing.T) {
		value, outcome, err := command.RunHistory(t.Context(), db, command.History[int]{
			Scope: scope, Lookup: lookup, DecideTx: noWrite,
		})
		check(t, err)
		if value != 7 || outcome != idempotency.OutcomeReplayed {
			t.Fatalf("lookup returned %d %q", value, outcome)
		}
	})
	t.Run("lookup_error", func(t *testing.T) {
		denied := errors.New("approval hidden")
		reader := oteltest.RecordMetrics(t)
		value, outcome, err := command.RunHistory(t.Context(), db, command.History[int]{
			Scope: scope, Observation: command.Observation{Denied: []error{denied}},
			Lookup:   func(context.Context, *pgx.Conn) (int, bool, error) { return 7, false, denied },
			DecideTx: noWrite,
		})
		if !errors.Is(err, denied) || value != 0 || outcome != "" {
			t.Fatalf("hidden history returned %d %q %v", value, outcome, err)
		}
		assertHistoryOutcome(t, oteltest.CollectMetrics(t, reader), "denied")
	})
	t.Run("miss_then_commit", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		request := scope
		request.Key = "new"
		var deadline time.Time
		var session *pgx.Conn
		before := pool.Stat().AcquireCount()
		value, outcome, err := command.RunHistory(t.Context(), db, command.History[int]{
			Scope: request,
			Lookup: func(ctx context.Context, conn *pgx.Conn) (int, bool, error) {
				session = conn
				deadline, _ = ctx.Deadline()
				var number int
				err := conn.QueryRow(ctx, lookupSQL, request.Key).Scan(&number)
				if errors.Is(err, pgx.ErrNoRows) {
					return 0, false, nil
				}
				return number, true, err
			},
			DecideTx: func(ctx context.Context, tx pgx.Tx) (int, postgres.Decision, error) {
				if until, ok := ctx.Deadline(); !ok || !until.Equal(deadline) || tx.Conn() != session {
					t.Fatal("lookup and transaction did not share the work deadline and session")
				}
				_, err := tx.Exec(ctx, insertSQL, request.Key, 8)
				return 8, postgres.CommitChanges, err
			},
		})
		check(t, err)
		if value != 8 || outcome != idempotency.OutcomeCreated || pool.Stat().AcquireCount()-before != 1 {
			t.Fatalf("new decision returned %d %q after %d acquisitions", value, outcome, pool.Stat().AcquireCount()-before)
		}
		assert(t, observer, "SELECT number=8 FROM app.decisions WHERE request_key='new'")
		assertHistoryOutcome(t, oteltest.CollectMetrics(t, reader), "created")
	})
	t.Run("return_existing", func(t *testing.T) {
		value, outcome, err := command.RunHistory(t.Context(), db, command.History[int]{
			Scope: scope,
			DecideTx: func(ctx context.Context, tx pgx.Tx) (int, postgres.Decision, error) {
				_, err := tx.Exec(ctx, insertSQL, "transient", 9)
				check(t, err)
				var saved int
				err = tx.QueryRow(ctx, lookupSQL, scope.Key).Scan(&saved)
				return saved, postgres.ReturnExisting, err
			},
		})
		check(t, err)
		if value != 7 || outcome != idempotency.OutcomeReplayed {
			t.Fatalf("transaction replay returned %d %q", value, outcome)
		}
		assert(t, observer, "SELECT NOT EXISTS(SELECT FROM app.decisions WHERE request_key='transient')")
	})
	t.Run("invalid_decision", func(t *testing.T) {
		value, outcome, err := command.RunHistory(t.Context(), db, command.History[int]{
			Scope: scope,
			DecideTx: func(ctx context.Context, tx pgx.Tx) (int, postgres.Decision, error) {
				_, err := tx.Exec(ctx, insertSQL, "invalid", 10)
				return 10, 0, err
			},
		})
		if !errors.Is(err, postgres.ErrDecision) || value != 0 || outcome != "" {
			t.Fatalf("missing decision returned %d %q %v", value, outcome, err)
		}
		assert(t, observer, "SELECT NOT EXISTS(SELECT FROM app.decisions WHERE request_key='invalid')")
	})
	t.Run("mapped_effect_error", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		mapped := db
		mapped.MapError = func(context.Context, error) postgres.Result {
			return postgres.Result{Outcome: "denied", Cause: "denied", Err: command.ErrDenied}
		}
		value, outcome, err := command.RunHistory(t.Context(), mapped, command.History[int]{
			Scope: scope,
			DecideTx: func(ctx context.Context, tx pgx.Tx) (int, postgres.Decision, error) {
				_, err := tx.Exec(ctx, insertSQL, "aborted", 11)
				check(t, err)
				return 11, postgres.CommitChanges, command.Required(pgx.ErrNoRows)
			},
		})
		if !errors.Is(err, command.ErrDenied) || value != 0 || outcome != "" {
			t.Fatalf("mapped error returned %d %q %v", value, outcome, err)
		}
		assert(t, observer, "SELECT NOT EXISTS(SELECT FROM app.decisions WHERE request_key='aborted')")
		assertHistoryOutcome(t, oteltest.CollectMetrics(t, reader), "aborted")
	})
	t.Run("lost_commit_reply", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		request := scope
		request.Key = "lost"
		h := command.History[int]{
			Scope: request,
			DecideTx: func(ctx context.Context, tx pgx.Tx) (int, postgres.Decision, error) {
				_, err := tx.Exec(ctx, insertSQL, request.Key, 12)
				if err == nil {
					gate.Hold()
				}
				return 12, postgres.CommitChanges, err
			},
		}
		var pending sync.WaitGroup
		var value int
		var outcome idempotency.Outcome
		var err error
		pending.Go(func() { value, outcome, err = command.RunHistory(t.Context(), db, h) })
		defer func() {
			gate.Drop()
			pending.Wait()
		}()
		gate.Wait(t)
		assert(t, observer, "SELECT number=12 FROM app.decisions WHERE request_key='lost'")
		if _, ok := oteltest.CollectMetrics(t, reader)["idempotency_outcomes_total"]; ok {
			t.Fatal("history was confirmed before the COMMIT reply")
		}
		gate.Drop()
		pending.Wait()
		if !errors.Is(err, postgres.ErrCommitUnknown) || value != 0 || outcome != "" {
			t.Fatalf("lost COMMIT confirmation returned %d %q %v", value, outcome, err)
		}
		assertHistoryOutcome(t, oteltest.CollectMetrics(t, reader), "unknown")
	})
}

func assertHistoryOutcome(t *testing.T, metrics map[string]metricdata.Metrics, want string) {
	t.Helper()
	points := oteltest.IntSumPoints(t, metrics, "idempotency_outcomes_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("history outcomes = %v", points)
	}
	if out, _ := points[0].Attributes.Value("op_outcome"); out.AsString() != want {
		t.Fatalf("history outcome = %v, want %s", out, want)
	}
}
