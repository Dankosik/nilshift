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

func mappedObserver(pool *pgxpool.Pool, sentinel error) Observer {
	return Observer{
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
}

func TestWriteObserverPhasesAndErrorMapping(t *testing.T) {
	pool := writeTestPool(t)
	logs := oteltest.CaptureLogs(t)

	sentinel := errors.New("mapped_unavailable")
	obs := mappedObserver(pool, sentinel)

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

	preCanceled, stopPre := context.WithCancel(t.Context())
	stopPre()
	if _, err := write(t.Context(), preCanceled, stubConn{
		beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			t.Fatal("BeginTx called on pre-canceled work context")
			return nil, nil
		},
		release: func() { released++ },
	}, defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		t.Fatal("save called on pre-canceled work context")
		return 0, 0, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled begin err = %v, want context.Canceled", err)
	}

	postBegin, stopPostBegin := context.WithCancel(t.Context())
	defer stopPostBegin()
	if _, err := write(t.Context(), postBegin, stubConn{
		beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			stopPostBegin()
			return stubTx{rollback: func(context.Context) error { return nil }}, nil
		},
		release: func() { released++ },
	}, defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		t.Fatal("save called after BeginTx cancellation")
		return 0, 0, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("post-begin canceled err = %v, want context.Canceled", err)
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

	inFlight, cancelInFlight := context.WithCancel(t.Context())
	defer cancelInFlight()
	if _, err := write(t.Context(), inFlight, connWith(stubTx{
		rollback: func(context.Context) error { return nil },
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		cancelInFlight()
		return 0, 0, pgconn.ErrConnClosed
	}); !errors.Is(err, pgconn.ErrConnClosed) || errors.Is(err, sentinel) {
		t.Fatalf("in-flight canceled write error = %v, want raw ErrConnClosed (classified as canceled)", err)
	}

	if v, err := write(t.Context(), t.Context(), connWith(stubTx{
		rollback: func(context.Context) error { return nil },
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		return 7, ReturnExisting, nil
	}); err != nil || v != 7 {
		t.Fatalf("unchanged write = (%d, %v), want (7, nil)", v, err)
	}

	if v, err := write(t.Context(), t.Context(), connWith(stubTx{
		rollback: func(context.Context) error {
			t.Fatal("rollback called after successful commit")
			return nil
		},
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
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

	workCtx, cancelWork := context.WithCancel(t.Context())
	if value, err := write(t.Context(), workCtx, connWith(stubTx{
		commit: func(context.Context) error {
			t.Fatal("commit called after work context canceled")
			return nil
		},
		rollback: func(context.Context) error { return nil },
	}, nil), defaultWriteOptions, obs, func(context.Context, pgx.Tx) (int, Decision, error) {
		cancelWork()
		return 5, CommitChanges, nil
	}); value != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled before commit returned (%d, %v), want (0, context.Canceled)", value, err)
	}

	if released != 10 {
		t.Fatalf("conn.Release calls = %d, want 10", released)
	}
	want := []string{
		"begin=unavailable/connection",
		"begin=canceled/canceled",
		"begin=canceled/canceled",
		"rollback=ok/none",
		"write=unavailable/connection",
		"rollback=timeout/deadline",
		"write=canceled/canceled",
		"rollback=ok/none",
		"write=ok/none",
		"rollback=ok/none",
		"write=ok/none",
		"commit=ok/none",
		"write=ok/none",
		"commit=outcome_unknown/connection",
		"write=ok/none",
		"commit=aborted/40001",
		"rollback=unavailable/connection",
		"write=ok/none",
		"before_commit=canceled/canceled",
		"rollback=ok/none",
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
	oteltest.SetLogOutput(t, io.Discard)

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

type stubLeasedConn struct {
	release func()
}

func (stubLeasedConn) Conn() *pgx.Conn { return nil }

func (c stubLeasedConn) Release() {
	if c.release != nil {
		c.release()
	}
}

func TestReadOnConnPhasesLatencyAndRelease(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	pool := writeTestPool(t)
	logs := oteltest.CaptureLogs(t)
	sentinel := errors.New("mapped_unavailable")
	obs := mappedObserver(pool, sentinel)

	released := 0
	synctest.Test(t, func(t *testing.T) {
		got, err := readOnConn(t.Context(), "get", stubLeasedConn{
			release: func() {
				released++
				time.Sleep(30 * time.Millisecond)
			},
		}, obs, func(context.Context, *pgx.Conn) (int, error) {
			time.Sleep(10 * time.Millisecond)
			return 42, nil
		})
		if err != nil || got != 42 {
			t.Fatalf("readOnConn ok = (%d, %v), want (42, nil)", got, err)
		}
	})

	durHist, ok := oteltest.CollectMetrics(t, reader)["db_operation_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok || len(durHist.DataPoints) != 1 || math.Abs(durHist.DataPoints[0].Sum-0.010) > 1e-6 {
		t.Fatalf("read duration histogram = %+v, want 0.010s isolated from release", durHist)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if got, err := readOnConn(ctx, "get", stubLeasedConn{
		release: func() {
			released++
			cancel()
		},
	}, obs, func(context.Context, *pgx.Conn) (int, error) {
		return 7, pgconn.ErrConnClosed
	}); got != 0 || !errors.Is(err, sentinel) {
		t.Fatalf("read error canceled during release = (%d, %v), want (0, mapped unavailable)", got, err)
	}

	inFlight, cancelInFlight := context.WithCancel(t.Context())
	defer cancelInFlight()
	if got, err := readOnConn(inFlight, "get", stubLeasedConn{
		release: func() { released++ },
	}, obs, func(context.Context, *pgx.Conn) (int, error) {
		cancelInFlight()
		return 7, pgconn.ErrConnClosed
	}); got != 0 || !errors.Is(err, pgconn.ErrConnClosed) || errors.Is(err, sentinel) {
		t.Fatalf("in-flight canceled read = (%d, %v), want (0, raw ErrConnClosed classified as canceled)", got, err)
	}

	if got, err := readOnConn(ctx, "get", stubLeasedConn{
		release: func() { released++ },
	}, obs, func(context.Context, *pgx.Conn) (int, error) {
		t.Fatal("query called on canceled context")
		return 0, nil
	}); got != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled read = (%d, %v), want (0, context.Canceled)", got, err)
	}

	var caught any
	func() {
		defer func() { caught = recover() }()
		_, _ = readOnConn(t.Context(), "get", stubLeasedConn{
			release: func() { released++ },
		}, obs, func(context.Context, *pgx.Conn) (int, error) {
			panic("read boom")
		})
	}()
	if caught != "read boom" {
		t.Fatalf("read panic = %v, want read boom", caught)
	}
	if released != 5 {
		t.Fatalf("read release calls = %d, want 5", released)
	}
	want := []string{
		"get=ok/none",
		"get=unavailable/connection",
		"get=canceled/canceled",
		"before_get=canceled/canceled",
	}
	if got := parsePhaseLogs(t, logs); !slices.Equal(got, want) {
		t.Fatalf("read phases = %v, want %v", got, want)
	}
}

func TestLookupOnConnPhasesLatencyAndRelease(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	pool := writeTestPool(t)
	logs := oteltest.CaptureLogs(t)
	sentinel := errors.New("mapped_unavailable")
	obs := mappedObserver(pool, sentinel)

	released := 0
	synctest.Test(t, func(t *testing.T) {
		got, done, err := lookupOnConn(t.Context(), stubLeasedConn{
			release: func() {
				released++
				time.Sleep(30 * time.Millisecond)
			},
		}, obs, func(context.Context, *pgx.Conn) (int, bool, error) {
			time.Sleep(15 * time.Millisecond)
			return 99, true, nil
		})
		if err != nil || !done || got != 99 {
			t.Fatalf("lookup hit = (%d, %t, %v), want (99, true, nil)", got, done, err)
		}
	})

	durHist, ok := oteltest.CollectMetrics(t, reader)["db_operation_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok || len(durHist.DataPoints) != 1 || math.Abs(durHist.DataPoints[0].Sum-0.015) > 1e-6 {
		t.Fatalf("replay duration histogram = %+v, want 0.015s isolated from release", durHist)
	}

	if got, done, err := lookupOnConn(t.Context(), stubLeasedConn{
		release: func() { t.Fatal("lookup miss released connection") },
	}, obs, func(context.Context, *pgx.Conn) (int, bool, error) {
		return 0, false, nil
	}); got != 0 || done || err != nil {
		t.Fatalf("lookup miss = (%d, %t, %v), want (0, false, nil)", got, done, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if got, done, err := lookupOnConn(ctx, stubLeasedConn{
		release: func() {
			released++
			cancel()
		},
	}, obs, func(context.Context, *pgx.Conn) (int, bool, error) {
		return 0, false, pgconn.ErrConnClosed
	}); got != 0 || !done || !errors.Is(err, sentinel) {
		t.Fatalf("lookup error canceled during release = (%d, %t, %v), want (0, true, mapped unavailable)", got, done, err)
	}

	inFlight, cancelInFlight := context.WithCancel(t.Context())
	defer cancelInFlight()
	if got, done, err := lookupOnConn(inFlight, stubLeasedConn{
		release: func() { released++ },
	}, obs, func(context.Context, *pgx.Conn) (int, bool, error) {
		cancelInFlight()
		return 0, false, pgconn.ErrConnClosed
	}); got != 0 || !done || !errors.Is(err, pgconn.ErrConnClosed) || errors.Is(err, sentinel) {
		t.Fatalf("in-flight canceled lookup = (%d, %t, %v), want (0, true, raw ErrConnClosed classified as canceled)", got, done, err)
	}

	if got, done, err := lookupOnConn(ctx, stubLeasedConn{
		release: func() { released++ },
	}, obs, func(context.Context, *pgx.Conn) (int, bool, error) {
		t.Fatal("lookup called on canceled context")
		return 0, false, nil
	}); got != 0 || !done || !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled lookup = (%d, %t, %v), want (0, true, context.Canceled)", got, done, err)
	}

	denied := errors.New("replay denied")
	if got, done, err := lookupOnConn(t.Context(), stubLeasedConn{
		release: func() { released++ },
	}, obs, func(context.Context, *pgx.Conn) (int, bool, error) {
		return 11, true, denied
	}); got != 0 || !done || !errors.Is(err, denied) {
		t.Fatalf("replay error = (%d, %t, %v), want (0, true, denied)", got, done, err)
	}

	var caught any
	func() {
		defer func() { caught = recover() }()
		_, _, _ = lookupOnConn(t.Context(), stubLeasedConn{
			release: func() { released++ },
		}, obs, func(context.Context, *pgx.Conn) (int, bool, error) {
			panic("lookup boom")
		})
	}()
	if caught != "lookup boom" {
		t.Fatalf("lookup panic = %v, want lookup boom", caught)
	}
	if released != 6 {
		t.Fatalf("lookup release calls = %d, want 6", released)
	}
	want := []string{
		"replay=ok/none",
		"lookup=unavailable/connection",
		"lookup=canceled/canceled",
		"lookup=canceled/canceled",
		"replay=failed/failed",
	}
	if got := parsePhaseLogs(t, logs); !slices.Equal(got, want) {
		t.Fatalf("lookup phases = %v, want %v", got, want)
	}
}

type cancelOnFirstErrContext struct {
	context.Context
	cancel   context.CancelFunc
	canceled bool
}

func (c *cancelOnFirstErrContext) Err() error {
	if !c.canceled {
		c.canceled = true
		c.cancel()
		return nil
	}
	return c.Context.Err()
}

func TestAcquireErrorPrefersParentCancellationOverWaitTimeout(t *testing.T) {
	base, cancel := context.WithCancel(t.Context())
	defer cancel()
	wait, stop := context.WithTimeoutCause(base, time.Second, ErrAcquireTimeout)
	defer stop()

	racedParent := &cancelOnFirstErrContext{Context: base, cancel: cancel}
	if got := acquireError(racedParent, wait); errors.Is(got, ErrAcquireTimeout) {
		t.Fatalf("acquireError under concurrent parent cancellation = %v, must not return ErrAcquireTimeout", got)
	}
	if got := acquireError(racedParent, wait); !errors.Is(got, context.Canceled) || errors.Is(got, ErrAcquireTimeout) {
		t.Fatalf("acquireError after parent cancellation = %v, want context.Canceled", got)
	}
}
