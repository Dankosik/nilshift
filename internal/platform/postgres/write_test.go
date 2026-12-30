package postgres

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/telemetry/oteltest"
)

func discardWriteLogs(t testing.TB) {
	t.Helper()
	oteltest.SetLogOutput(t, io.Discard)
}

type stubTx struct {
	pgx.Tx
	commit   func(context.Context) error
	rollback func(context.Context) error
}

func (tx stubTx) Commit(ctx context.Context) error {
	if tx.commit != nil {
		return tx.commit(ctx)
	}
	return nil
}

func (tx stubTx) Rollback(ctx context.Context) error {
	if tx.rollback != nil {
		return tx.rollback(ctx)
	}
	return pgx.ErrTxClosed
}

type stubConn struct {
	beginTx func(context.Context, pgx.TxOptions) (pgx.Tx, error)
	release func()
}

func (c stubConn) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return c.beginTx(ctx, txOptions)
}

func (c stubConn) Release() {
	if c.release != nil {
		c.release()
	}
}

func writeTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:55432/ledger2?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func parsePhaseLogs(t *testing.T, buf *oteltest.LogBuffer) []string {
	t.Helper()
	raw := bytes.TrimSpace(buf.Bytes())
	if len(raw) == 0 {
		return nil
	}
	var phases []string
	for line := range bytes.SplitSeq(raw, []byte{'\n'}) {
		var ev struct {
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
			Cause   string `json:"cause"`
		}
		if err := json.Unmarshal(line, &ev); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		phases = append(phases, ev.Phase+"="+ev.Outcome+"/"+ev.Cause)
	}
	return phases
}

func TestWriteObserverPhasesAndErrorMapping(t *testing.T) {
	pool := writeTestPool(t)
	logs := oteltest.CaptureLogs(t)

	sentinel := errors.New("mapped_unavailable")
	obs := Observer{
		Pool:    pool,
		Message: "ledger postgres",
		MapError: func(ctx context.Context, err error) Result {
			kind, outcome, cause := TechnicalOutcome(ctx, err)
			if kind == Unavailable {
				return Result{Outcome: outcome, Cause: cause, Err: sentinel}
			}
			return Result{Outcome: outcome, Cause: cause, Err: err}
		},
	}

	released := 0
	connWith := func(tx pgx.Tx, beginErr error) stubConn {
		return stubConn{
			beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				return tx, beginErr
			},
			release: func() { released++ },
		}
	}

	if _, err := write(t.Context(), t.Context(), connWith(nil, pgconn.ErrConnClosed), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		t.Fatal("save called after BeginTx failure")
		return 0, 0, nil
	}); !errors.Is(err, sentinel) {
		t.Fatalf("begin failure err = %v, want mapped unavailable", err)
	}

	op, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := write(op, op, connWith(stubTx{
		rollback: func(context.Context) error {
			cancel()
			return context.DeadlineExceeded
		},
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		return 0, 0, pgconn.ErrConnClosed
	}); !errors.Is(err, sentinel) {
		t.Fatalf("write failure after cancellation during rollback = %v, want mapped unavailable", err)
	}

	if v, err := write(t.Context(), t.Context(), connWith(stubTx{
		rollback: func(context.Context) error { return nil },
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		return 7, ReturnExisting, nil
	}); err != nil || v != 7 {
		t.Fatalf("unchanged write = (%d, %v), want (7, nil)", v, err)
	}

	if v, err := write(t.Context(), t.Context(), connWith(stubTx{}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		return 9, CommitChanges, nil
	}); err != nil || v != 9 {
		t.Fatalf("committed write = (%d, %v), want (9, nil)", v, err)
	}

	if value, err := write(t.Context(), t.Context(), connWith(stubTx{
		commit: func(context.Context) error { return io.ErrUnexpectedEOF },
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		return 1, CommitChanges, nil
	}); value != 0 || !errors.Is(err, ErrCommitUnknown) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("lost commit response returned (%d, %v), want no value and unknown outcome", value, err)
	}

	serialization := &pgconn.PgError{Code: "40001"}
	if value, err := write(t.Context(), t.Context(), connWith(stubTx{
		commit:   func(context.Context) error { return serialization },
		rollback: func(context.Context) error { return pgconn.ErrConnClosed },
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		return 1, CommitChanges, nil
	}); value != 0 || !errors.Is(err, ErrCommitAborted) || !errors.Is(err, serialization) {
		t.Fatalf("serialization failure returned (%d, %v), want no value and confirmed abort with cause", value, err)
	}

	if released != 6 {
		t.Fatalf("conn.Release calls = %d, want 6", released)
	}
	want := []string{
		"begin=unavailable/connection",
		"write=unavailable/connection",
		"rollback=timeout/deadline",
		"write=ok/none",
		"rollback=ok/none",
		"write=ok/none",
		"commit=ok/none",
		"write=ok/none",
		"commit=outcome_unknown/connection",
		"write=ok/none",
		"commit=aborted/40001",
		"rollback=unavailable/connection",
	}
	if got := parsePhaseLogs(t, logs); !slices.Equal(got, want) {
		t.Fatalf("observed phases = %v, want %v", got, want)
	}
}

func TestInvalidDecisionReportsWriteFailure(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	obs := Observer{Pool: writeTestPool(t), MapError: func(context.Context, error) Result {
		return Result{Outcome: "unavailable", Cause: "target", Err: ErrTarget}
	}}
	conn := stubConn{beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
		return stubTx{rollback: func(context.Context) error { return nil }}, nil
	}}
	for _, decision := range []Decision{0, 255} {
		ctx, cancel := context.WithCancel(t.Context())
		got, err := write(ctx, ctx, conn, defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
			cancel()
			return 42, decision, nil
		})
		cancel()
		if got != 0 || !errors.Is(err, ErrDecision) {
			t.Fatalf("decision %d returned (%d, %v), want no result and ErrDecision", decision, got, err)
		}
	}
	var failures int64
	for _, dp := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "db_operations_total") {
		phase, _ := dp.Attributes.Value("db.phase")
		if phase.AsString() == "rollback" {
			continue
		}
		outcome, _ := dp.Attributes.Value("db.outcome")
		if phase.AsString() != "write" || outcome.AsString() != "failed" {
			t.Fatalf("unexpected operation after invalid decision: %v", dp.Attributes.ToSlice())
		}
		failures += dp.Value
	}
	if failures != 2 {
		t.Fatalf("write failures = %d, want 2", failures)
	}
}

func TestWriteIsolatesPhaseLatencyFromRollbackAndRelease(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	pool := writeTestPool(t)
	discardWriteLogs(t)

	obs := Observer{Pool: pool, Message: "ledger postgres"}
	synctest.Test(t, func(t *testing.T) {
		conn := stubConn{
			beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				return stubTx{
					rollback: func(context.Context) error {
						time.Sleep(40 * time.Millisecond)
						return nil
					},
				}, nil
			},
			release: func() {
				time.Sleep(30 * time.Millisecond)
			},
		}
		_, err := write(t.Context(), t.Context(), conn, defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
			time.Sleep(10 * time.Millisecond)
			return 0, 0, errors.New("write failed")
		})
		if err == nil {
			t.Fatal("expected write error")
		}
	})

	metricsByName := oteltest.CollectMetrics(t, reader)
	durHist, ok := metricsByName["db_operation_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("missing db_operation_duration_seconds histogram")
	}
	gotByPhase := map[string]float64{}
	for _, dp := range durHist.DataPoints {
		phase, _ := dp.Attributes.Value("db.phase")
		gotByPhase[phase.AsString()] = dp.Sum
	}
	if math.Abs(gotByPhase["write"]-0.010) > 1e-6 {
		t.Fatalf("write duration = %vs, want 0.010s (isolated from rollback and release)", gotByPhase["write"])
	}
	if math.Abs(gotByPhase["rollback"]-0.040) > 1e-6 {
		t.Fatalf("rollback duration = %vs, want 0.040s (isolated from release)", gotByPhase["rollback"])
	}
}

func TestWriteCommitPanicDoesNotEmitCommitOK(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	pool := writeTestPool(t)
	logs := oteltest.CaptureLogs(t)

	obs := Observer{Pool: pool, Message: "ledger postgres"}
	rolledBack := false
	released := false
	conn := stubConn{
		beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			return stubTx{
				commit: func(context.Context) error {
					panic("commit boom")
				},
				rollback: func(context.Context) error {
					rolledBack = true
					return nil
				},
			}, nil
		},
		release: func() { released = true },
	}

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = write(t.Context(), t.Context(), conn, defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
			return 1, CommitChanges, nil
		})
	}()
	if recovered != "commit boom" {
		t.Fatalf("recovered = %v, want commit boom", recovered)
	}
	if !rolledBack || !released {
		t.Fatalf("rolledBack=%t released=%t, want both true", rolledBack, released)
	}
	want := []string{"write=ok/none", "rollback=ok/none"}
	if got := parsePhaseLogs(t, logs); !slices.Equal(got, want) {
		t.Fatalf("observed phases after commit panic = %v, want %v", got, want)
	}
	metricsByName := oteltest.CollectMetrics(t, reader)
	if m, ok := metricsByName["db_commit_outcomes_total"]; ok {
		t.Fatalf("db_commit_outcomes_total unexpectedly emitted after commit panic: %+v", m)
	}
}
