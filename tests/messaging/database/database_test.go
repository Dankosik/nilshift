//go:build integration

package database_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/tests/fixtures/pgtest"
)

const fixture = "../../../tests/messaging"

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("operation failed: %T, SQLSTATE %s", err, state(err))
	}
}

func state(err error) string {
	if e, ok := errors.AsType[*pgconn.PgError](err); ok {
		return e.Code
	}
	return ""
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func sql(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	_, err := c.Exec(t.Context(), statement)
	check(t, err)
}

func sqlCleanup(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	_, _ = c.Exec(cleanCtx, statement)
}

func assert(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	var ok bool
	check(t, c.QueryRow(t.Context(), statement).Scan(&ok))
	if !ok {
		t.Fatalf("failed assertion: %s", statement)
	}
}

func assertSQL(t *testing.T, ctx context.Context, c *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, c.QueryRow(ctx, query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("failed assertion: %s", query)
	}
}

func platformSchema(t *testing.T, parts ...string) string {
	t.Helper()
	elems := append([]string{"..", "..", "..", "internal", "platform"}, parts...)
	return string(read(t, filepath.Join(elems...)))
}

func deny(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	if _, err := c.Exec(t.Context(), statement); state(err) != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected insufficient privilege for %s, got %s", statement, state(err))
	}
}

func migration(t *testing.T, cmd *exec.Cmd, want string) {
	t.Helper()
	out, err := cmd.CombinedOutput()
	if (err == nil) != strings.HasPrefix(want, "applied=") || strings.TrimSpace(string(out)) != want {
		t.Fatalf("expected %s, got %q (%v)", want, out, err)
	}
}

func openPool(t *testing.T, c *pgtest.Cluster, login string) *pgxpool.Pool {
	t.Helper()
	cfg := c.Config(login)
	open := postgres.NewPool
	if strings.HasSuffix(login, "_worker") {
		open = postgres.NewWorkerPool
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := open(ctx, cfg.Database, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))
	return pool
}

func dropOwner(t *testing.T, c *pgtest.Cluster, owner string) {
	t.Helper()
	admin := connect(t, c.AdminDSN("postgres"))
	sql(t, admin, "DROP DATABASE IF EXISTS "+pgx.Identifier{owner}.Sanitize()+" WITH (FORCE)")
	sql(t, admin, fmt.Sprintf(`DO $$
DECLARE r record;
BEGIN
	FOR r IN SELECT rolname FROM pg_roles WHERE rolname LIKE '%s\_%%' ESCAPE '\' LOOP
		EXECUTE format('DROP ROLE IF EXISTS %%I', r.rolname);
	END LOOP;
END $$;`, owner))
}

func TestDatabase(t *testing.T) {
	c := pgtest.Start(t)
	t.Run("worker_roles", func(t *testing.T) {
		dropOwner(t, c, "orders")
		testWorkerRoles(t, c)
	})
	t.Run("pool_and_transactions", func(t *testing.T) { testPoolAndTransactions(t, c) })
	t.Run("river_privileges", func(t *testing.T) {
		dropOwner(t, c, "orders")
		testRiverPrivileges(t, c)
	})
	t.Run("river_migration", func(t *testing.T) {
		dropOwner(t, c, "orders")
		testRiverMigration(t, c)
	})
	t.Run("migration_and_schema_contracts", func(t *testing.T) {
		dropOwner(t, c, "invitations")
		testMigrationAndSchemaContracts(t, c)
	})
	t.Run("command_required_effect_outcome", func(t *testing.T) { testCommandRequiredEffectOutcome(t, c) })
	t.Run("command_reply_after_commit", func(t *testing.T) { testCommandReplyAfterCommit(t, c) })
	t.Run("run_history", func(t *testing.T) { testRunHistory(t, c) })
	t.Run("legacy_receipt_scope", func(t *testing.T) { testLegacyReceiptScope(t, c) })
	t.Run("parcel_mail_ownership", func(t *testing.T) { testParcelMailOwnership(t, c) })
	t.Run("migration_diagnostics", func(t *testing.T) { testMigrationDiagnostics(t, c) })
	t.Run("outbox_coverage", func(t *testing.T) {
		dropOwner(t, c, "orders")
		dropOwner(t, c, "invitations")
		testOutboxCoverage(t, c)
	})
	t.Run("platform_boundaries", func(t *testing.T) {
		dropOwner(t, c, "orders")
		testPlatformBoundaries(t, c)
	})
}

func testWorkerRoles(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "orders", "app")
	owner := connect(t, c.AdminDSN("orders"))
	sql(t, owner, "GRANT TEMP ON DATABASE orders TO orders_migrator")
	migration(t, c.Migration(t, fixture+"/orders", "orders"), "postgres_target")
	sql(t, owner, "REVOKE TEMP ON DATABASE orders FROM orders_migrator")
	migration(t, c.Migration(t, fixture+"/orders", "orders"), "migration_failed stage=goose version=1 sqlstate=42704")
	assert(t, owner, "SELECT to_regclass('app.order_draft') IS NULL")
	c.Provision(t, "../../../examples/audit")
	auditAdmin := connect(t, c.AdminDSN("audit"))
	sql(t, auditAdmin, "GRANT pg_monitor TO audit_worker")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	badPool, err := postgres.NewWorkerPool(ctx, "audit", c.Config("audit_worker"))
	check(t, err)
	if err := badPool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("expected ErrTarget for worker with pg_monitor, got %v", err)
	}
	badPool.Close()
	sql(t, auditAdmin, "REVOKE pg_monitor FROM audit_worker; GRANT USAGE ON SCHEMA migrations TO audit_worker")
	badPool, err = postgres.NewWorkerPool(ctx, "audit", c.Config("audit_worker"))
	check(t, err)
	if err := badPool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("expected ErrTarget for worker with migrations usage, got %v", err)
	}
	badPool.Close()
	if err := worker.Run(ctx, worker.Options{
		Owner: "audit", ServiceName: "audit-worker", Postgres: c.Config("audit_worker"),
	}, func(context.Context, *pgxpool.Pool) error {
		t.Fatal("worker launched with invalid migrations access")
		return nil
	}); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("worker with migrations usage returned %v, want ErrTarget", err)
	}
	sql(t, auditAdmin, "REVOKE USAGE ON SCHEMA migrations FROM audit_worker")
	migration(t, c.Migration(t, "../../../examples/audit", "audit"), "applied=0")
	audit := connect(t, c.DSN("audit_worker"))
	assert(t, audit, "SELECT session_user='audit_worker' AND to_regrole('audit_app') IS NULL")
	for _, statement := range []string{"CREATE TABLE app.extra(v int)", "CREATE TEMP TABLE extra(v int)", "SELECT * FROM migrations.applied_checksums"} {
		deny(t, audit, statement)
	}
	if _, err := pgx.Connect(ctx, strings.Replace(c.DSN("audit_worker"), "/audit?", "/orders?", 1)); state(err) != pgerrcode.InsufficientPrivilege {
		t.Fatal("worker able to connect across services")
	}
	started := false
	check(t, worker.Run(ctx, worker.Options{
		Owner: "audit", ServiceName: "audit-worker", Postgres: c.Config("audit_worker"),
	}, func(_ context.Context, pool *pgxpool.Pool) error {
		started = true
		if pool.Stat().IdleConns() == 0 {
			t.Fatal("worker launched with an untested pool")
		}
		return nil
	}))
	if !started {
		t.Fatal("worker did not launch after restoring access")
	}
}

func testPoolAndTransactions(t *testing.T, c *pgtest.Cluster) {
	t.Run("worker_transaction_retry_after_rollback", func(t *testing.T) { testWorkerTransactionRetryAfterRollback(t, c) })
	t.Run("write_barrier_diagnostics", func(t *testing.T) { testWriteBarrierDiagnostics(t, c) })
	t.Run("worker_write_timeouts", func(t *testing.T) { testWorkerWriteTimeouts(t, c) })
	t.Run("operation_single_connection", func(t *testing.T) { testOperationSingleConnection(t, c) })
	t.Run("pool_check_target_and_timeouts", func(t *testing.T) { testPoolCheckTargetPerConnectionAndTimeouts(t, c) })
	t.Run("external_app_pool", func(t *testing.T) { testExternalAppPool(t, c) })
	t.Run("pool_primary_write_requirements", func(t *testing.T) { testPoolPrimaryWriteRequirements(t, c) })
	t.Run("readiness_under_database_pressure", func(t *testing.T) { testReadinessUnderDatabasePressure(t, c) })
	t.Run("panic_releases_slot", func(t *testing.T) { testPanicReleasesSlot(t, c) })
}

type rollbackPanicTracer struct{}

func (rollbackPanicTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if q.SQL == "rollback" {
		panic("rollback tracer")
	}
	return ctx
}

func (rollbackPanicTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type panickingLogWriter struct{}

func (panickingLogWriter) Write([]byte) (int, error) { panic("synthetic_log_panic") }

func testPanicReleasesSlot(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "panicslot", "app")
	cfg := c.Config("panicslot_app")
	cfg.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	base, err := postgres.NewPool(ctx, "panicslot", cfg)
	check(t, err)
	defer base.Close()

	for _, tc := range []struct {
		name string
		run  func(context.Context, *pgxpool.Pool)
	}{
		{"write", func(ctx context.Context, pool *pgxpool.Pool) {
			db := postgres.Operation{Pool: pool, AcquireTimeout: time.Second}
			_, _ = db.Write(ctx, nil, func(context.Context, pgx.Tx) (int, postgres.Decision, error) {
				return 0, postgres.ReturnExisting, nil
			})
		}},
		{"transact", func(ctx context.Context, pool *pgxpool.Pool) {
			_ = postgres.Transact(ctx, pool, func(pgx.Tx) error { return errors.New("reject write") })
		}},
	} {
		t.Run("rollback_"+tc.name, func(t *testing.T) {
			pCfg := base.Config()
			pCfg.ConnConfig.Tracer = rollbackPanicTracer{}
			pool, err := pgxpool.NewWithConfig(ctx, pCfg)
			check(t, err)
			defer func() { check(t, postgres.ClosePool(ctx, pool)) }()
			var caught any
			func() {
				defer func() { caught = recover() }()
				tc.run(ctx, pool)
			}()
			if caught != "rollback tracer" {
				t.Fatalf("rollback panic = %v, want rollback tracer", caught)
			}
			if err := pool.Ping(ctx); err != nil {
				t.Fatalf("could not reuse single-slot pool after rollback panic: %T", err)
			}
		})
	}

	t.Run("acquire_diagnostic", func(t *testing.T) {
		observer := postgres.Observer{Pool: base, Message: "database postgres"}
		var caught any
		func() {
			prev := slog.Default()
			defer slog.SetDefault(prev)
			slog.SetDefault(correlation.NewLogger(panickingLogWriter{}))
			defer func() { caught = recover() }()
			conn, err := observer.Acquire(ctx, time.Second, 0)
			check(t, err)
			conn.Release()
		}()
		if got := base.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("acquire diagnostic panic leaked %d connections", got)
		}
		if caught != "synthetic_log_panic" {
			t.Fatalf("unexpected panic from acquire diagnostic: %v", caught)
		}
		check(t, base.Ping(ctx))
	})
}

func testWorkerTransactionRetryAfterRollback(t *testing.T, c *pgtest.Cluster) {
	reader := oteltest.RecordMetrics(t)
	c.Prepare(t, "retry", "worker")
	admin := connect(t, c.AdminDSN("retry"))
	sql(t, admin, "CREATE TABLE app.effects (id int PRIMARY KEY); GRANT INSERT ON app.effects TO retry_worker")
	cfg := c.Config("retry_worker")
	cfg.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "retry", cfg)
	check(t, err)
	defer pool.Close()

	insert := func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO app.effects VALUES (1)")
		return err
	}
	rejected := errors.New("worker rejected effect")
	err = postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		check(t, insert(tx))
		return rejected
	})
	if !errors.Is(err, rejected) {
		t.Fatalf("worker failure returned %v, want callback error", err)
	}
	attempt, stop := context.WithCancel(ctx)
	defer stop()
	err = postgres.Transact(attempt, pool, func(tx pgx.Tx) error {
		check(t, insert(tx))
		stop()
		return nil
	})
	if !errors.Is(err, postgres.ErrCommitAborted) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled commit returned %v, want aborted and canceled", err)
	}
	check(t, postgres.Transact(ctx, pool, insert))
	assert(t, admin, "SELECT count(*) = 1 FROM app.effects WHERE id = 1")
	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "db_commit_outcomes_total")
	counts := map[string]int64{}
	for _, point := range points {
		outcome, _ := point.Attributes.Value("db.outcome")
		counts[outcome.AsString()] += point.Value
	}
	if len(counts) != 2 || counts["aborted"] != 1 || counts["ok"] != 1 {
		t.Fatalf("worker commit outcomes = %v, want one aborted and one successful commit", counts)
	}
}

func testWriteBarrierDiagnostics(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "barrier", "app")
	control := connect(t, c.AdminDSN("barrier"))
	err := postgrestest.ConcurrentWrites(t.Context(), control, pgx.Identifier{"app", "missing"}, 1, func(context.Context, int) error {
		t.Error("writer started without a table lock")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "cause=42P01") || strings.Contains(err.Error(), "does not exist") || state(err) != "" {
		t.Fatalf("expected a redacted undefined-table diagnostic, got %v", err)
	}
	assert(t, control, "SELECT true")
}

func testWorkerWriteTimeouts(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "timeouts", "worker")
	cfg := c.Config("timeouts_worker")
	cfg.MaxConns = 1
	cfg.WriteLockTimeoutMillis, cfg.WriteStatementTimeoutMillis = 810, 920
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "timeouts", cfg)
	check(t, err)
	defer pool.Close()
	conn, err := pool.Acquire(ctx)
	check(t, err)
	pid := conn.Conn().PgConn().PID()
	wait, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	err = postgres.TransactWithWriteTimeouts(wait, pool, func(pgx.Tx) error { return errors.New("acquired occupied pool") })
	stop()
	conn.Release()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for sole connection: %v", err)
	}
	settings := func(lock, statement string) func(pgx.Tx) error {
		return func(tx pgx.Tx) error {
			var gotLock, gotStatement, isolation string
			check(t, tx.QueryRow(ctx, `SELECT current_setting('lock_timeout'), current_setting('statement_timeout'),
				current_setting('transaction_isolation')`).Scan(&gotLock, &gotStatement, &isolation))
			if tx.Conn().PgConn().PID() != pid || gotLock != lock || gotStatement != statement || isolation != "read committed" {
				t.Fatalf("pid=%d lock=%s statement=%s isolation=%s", tx.Conn().PgConn().PID(), gotLock, gotStatement, isolation)
			}
			return nil
		}
	}
	check(t, postgres.TransactWithWriteTimeouts(ctx, pool, settings("810ms", "920ms")))
	rejected := errors.New("worker rejected write")
	err = postgres.TransactWithWriteTimeouts(ctx, pool, func(pgx.Tx) error { return rejected })
	if !errors.Is(err, rejected) {
		t.Fatalf("worker write error = %v, want %v", err, rejected)
	}
	check(t, postgres.Transact(ctx, pool, settings("75ms", "250ms")))
}

type cancelOnAcquireLog func()

func (cancel cancelOnAcquireLog) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"phase":"acquire"`)) {
		cancel()
	}
	return len(p), nil
}

type cancelAfterBegin func()

func (cancelAfterBegin) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (cancel cancelAfterBegin) TraceQueryEnd(_ context.Context, conn *pgx.Conn, _ pgx.TraceQueryEndData) {
	if conn.PgConn().TxStatus() == 'T' {
		cancel()
	}
}

func checkBeginCancellation(t *testing.T, ctx context.Context, db postgres.Operation) {
	t.Helper()
	write := func(call context.Context, single *pgxpool.Pool, work func(pgx.Tx) error) error {
		writer := db
		writer.Pool = single
		_, err := writer.Write(call, nil, func(_ context.Context, tx pgx.Tx) (int, postgres.Decision, error) {
			return 0, postgres.ReturnExisting, work(tx)
		})
		return err
	}
	for _, tc := range []struct {
		name string
		run  func(context.Context, *pgxpool.Pool, func(pgx.Tx) error) error
	}{
		{"Write", write},
		{"Transact", postgres.Transact},
		{"TransactWithWriteTimeouts", postgres.TransactWithWriteTimeouts},
	} {
		verify := func(t *testing.T, atCheckout bool) {
			t.Helper()
			call, cancel := context.WithCancel(ctx)
			defer cancel()
			config := db.Pool.Config()
			armed := false
			if atCheckout {
				config.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
					if armed {
						cancel()
					}
					return true, nil
				}
			} else {
				config.ConnConfig.Tracer = cancelAfterBegin(cancel)
			}
			single, err := pgxpool.NewWithConfig(ctx, config)
			check(t, err)
			defer func() { check(t, postgres.ClosePool(ctx, single)) }()
			var before, after int32
			check(t, single.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&before))
			armed = true
			err = tc.run(call, single, func(pgx.Tx) error {
				t.Error("started work after cancellation")
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation during begin returned %v", err)
			}
			check(t, single.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&after))
			if before != after {
				t.Fatalf("canceled begin replaced backend %d with %d", before, after)
			}
		}
		t.Run("canceled at checkout/"+tc.name, func(t *testing.T) { verify(t, true) })
		t.Run("canceled after begin/"+tc.name, func(t *testing.T) { verify(t, false) })
	}
}

func testOperationSingleConnection(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "singleconn", "app")
	admin := connect(t, c.AdminDSN("singleconn"))
	sql(t, admin, "CREATE TABLE app.effects (id int PRIMARY KEY); GRANT SELECT, INSERT ON app.effects TO singleconn_app")
	cfg := c.Config("singleconn_app")
	cfg.MaxConns = 1
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	pool, err := postgres.NewPool(ctx, "singleconn", cfg)
	check(t, err)
	defer pool.Close()
	db := postgres.Operation{Pool: pool, AcquireTimeout: time.Second, CommitReserve: time.Second}
	checkBeginCancellation(t, ctx, db)
	t.Run("late acquisition", func(t *testing.T) {
		config := pool.Config()
		delay := false
		config.PrepareConn = func(wait context.Context, _ *pgx.Conn) (bool, error) {
			if delay {
				delay = false
				<-wait.Done()
			}
			return true, nil
		}
		single, err := pgxpool.NewWithConfig(ctx, config)
		check(t, err)
		defer func() { check(t, postgres.ClosePool(ctx, single)) }()
		check(t, single.Ping(ctx))
		delay = true
		conn, err := (postgres.Observer{Pool: single}).Acquire(ctx, 50*time.Millisecond, 0)
		if conn != nil {
			conn.Release()
			t.Fatal("received a connection after the wait budget expired")
		}
		if delay || !errors.Is(err, postgres.ErrAcquireTimeout) || ctx.Err() != nil || single.Stat().AcquiredConns() != 0 {
			t.Fatalf("late acquisition: %v, caller: %v, held: %d", err, ctx.Err(), single.Stat().AcquiredConns())
		}
		check(t, single.Ping(ctx))
	})
	t.Run("canceled after acquisition", func(t *testing.T) {
		call, cancel := context.WithCancel(ctx)
		defer cancel()
		oteltest.SetLogOutput(t, cancelOnAcquireLog(cancel))
		reader := db
		reader.Message = "read"
		_, err := reader.Read(call, "read", time.Second, func(context.Context, *pgx.Conn) (int, error) {
			t.Fatal("canceled read reached the query")
			return 0, nil
		})
		if !errors.Is(err, context.Canceled) || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("canceled read: %v, held: %d", err, pool.Stat().AcquiredConns())
		}
		check(t, pool.Ping(ctx))
	})
	t.Run("canceled before lookup", func(t *testing.T) {
		call, cancel := context.WithCancel(ctx)
		defer cancel()
		oteltest.SetLogOutput(t, cancelOnAcquireLog(cancel))
		writer := db
		writer.Message = "write"
		_, err := writer.Write(call, func(context.Context, *pgx.Conn) (int, bool, error) {
			t.Fatal("canceled write reached the lookup")
			return 0, false, nil
		}, func(context.Context, pgx.Tx) (int, postgres.Decision, error) {
			t.Fatal("canceled write reached the transaction")
			return 0, 0, nil
		})
		if !errors.Is(err, context.Canceled) || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("canceled write: %v, held: %d", err, pool.Stat().AcquiredConns())
		}
		check(t, pool.Ping(ctx))
	})
	lookup := func(work context.Context, conn *pgx.Conn) (int, bool, error) {
		var id int
		err := conn.QueryRow(work, "SELECT id FROM app.effects WHERE id = 1").Scan(&id)
		return id, err == nil, err
	}
	insert := func(id int, decision postgres.Decision, failure error, cancel context.CancelFunc) func(context.Context, pgx.Tx) (int, postgres.Decision, error) {
		return func(work context.Context, tx pgx.Tx) (int, postgres.Decision, error) {
			_, err := tx.Exec(work, "INSERT INTO app.effects VALUES ($1)", id)
			check(t, err)
			if cancel != nil {
				cancel()
			}
			return id, decision, failure
		}
	}
	rejected := errors.New("effect rejected")
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, step := range []struct {
		name   string
		ctx    context.Context
		lookup func(context.Context, *pgx.Conn) (int, bool, error)
		save   func(context.Context, pgx.Tx) (int, postgres.Decision, error)
		want   int
		fail   error
	}{
		{"create", ctx, nil, insert(1, postgres.CommitChanges, nil, nil), 1, nil},
		{"replay", ctx, lookup, nil, 1, nil},
		{"unchanged", ctx, nil, insert(2, postgres.ReturnExisting, nil, nil), 2, nil},
		{"error", ctx, nil, insert(2, postgres.CommitChanges, rejected, nil), 0, rejected},
		{"missing decision", ctx, nil, insert(2, 0, nil, nil), 0, postgres.ErrDecision},
		{"unknown decision", ctx, nil, insert(2, 255, nil, nil), 0, postgres.ErrDecision},
		{"cancel", attempt, nil, insert(2, postgres.CommitChanges, nil, cancel), 0, context.Canceled},
		{"recover", ctx, nil, insert(2, postgres.CommitChanges, nil, nil), 2, nil},
	} {
		before := pool.Stat().AcquireCount()
		got, err := db.Write(step.ctx, step.lookup, step.save)
		if got != step.want || !errors.Is(err, step.fail) {
			t.Fatalf("%s returned (%d, %v), want (%d, %v)", step.name, got, err, step.want, step.fail)
		}
		if stat := pool.Stat(); stat.AcquireCount() != before+1 || stat.AcquiredConns() != 0 {
			t.Fatalf("%s acquired %d connections and left %d checked out", step.name, stat.AcquireCount()-before, stat.AcquiredConns())
		}
		if step.fail != nil {
			assert(t, admin, "SELECT NOT EXISTS (SELECT FROM app.effects WHERE id = 2)")
		}
	}
	assert(t, admin, "SELECT array_agg(id ORDER BY id) = ARRAY[1,2] FROM app.effects")
	t.Run("completed replay survives cancellation", func(t *testing.T) {
		call, cancel := context.WithCancel(ctx)
		defer cancel()
		got, err := db.Write(call, func(work context.Context, conn *pgx.Conn) (int, bool, error) {
			id, found, err := lookup(work, conn)
			cancel()
			return id, found, err
		}, nil)
		if err != nil || got != 1 || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("replay returned (%d, %v), held: %d", got, err, pool.Stat().AcquiredConns())
		}
	})
	t.Run("canceled_lookup_miss_preserves_session", func(t *testing.T) {
		attempt, cancel := context.WithCancel(ctx)
		defer cancel()
		var before, after int32
		_, err := db.Write(attempt, func(work context.Context, conn *pgx.Conn) (int, bool, error) {
			check(t, conn.QueryRow(work, "SELECT pg_backend_pid()").Scan(&before))
			cancel()
			return 0, false, nil
		}, func(context.Context, pgx.Tx) (int, postgres.Decision, error) {
			t.Fatal("save called after cancellation")
			return 0, 0, nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("write after canceled lookup = %v, want context.Canceled", err)
		}
		check(t, pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&after))
		if before != after {
			t.Fatalf("canceled lookup replaced backend %d with %d", before, after)
		}
	})
	b := postgres.DefaultWriteBudget()
	b.AcquireTimeout = time.Second
	update, err := b.Bind(1500, postgres.Observer{Pool: pool})
	check(t, err)
	save := func(work context.Context, tx pgx.Tx) (int, error) {
		deadline, ok := work.Deadline()
		if !ok || time.Until(deadline) > b.Timeout-b.CommitReserve {
			t.Fatal("update did not bound work before commit")
		}
		_, err := tx.Exec(work, "INSERT INTO app.effects VALUES (3)")
		return 3, err
	}
	got, err := update.Update(ctx, func(work context.Context, tx pgx.Tx) (int, error) {
		value, err := save(work, tx)
		check(t, err)
		return value, rejected
	})
	if got != 0 || !errors.Is(err, rejected) {
		t.Fatalf("rejected update returned (%d, %v)", got, err)
	}
	got, err = update.Update(ctx, save)
	check(t, err)
	if got != 3 || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("update returned %d with %d connections still acquired", got, pool.Stat().AcquiredConns())
	}
	assert(t, admin, "SELECT array_agg(id ORDER BY id) = ARRAY[1,2,3] FROM app.effects")
}

func testPoolCheckTargetPerConnectionAndTimeouts(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "target", "app,worker")
	owner := connect(t, c.AdminDSN("target"))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cfg := c.Config("target_app")
	cfg.MaxConns = 2
	cfg.LockTimeoutMillis = 120
	cfg.StatementTimeoutMillis = 340
	cfg.IdleInTxTimeoutMillis = 2500
	cfg.WriteLockTimeoutMillis = 820
	cfg.WriteStatementTimeoutMillis = 930

	pool, err := postgres.NewPool(ctx, "target", cfg)
	check(t, err)
	t.Cleanup(pool.Close)

	conn1, err := pool.Acquire(ctx)
	check(t, err)
	defer conn1.Release()

	var pid1 int32
	var lockT, stmtT, idleT string
	check(t, conn1.QueryRow(ctx, `SELECT pg_backend_pid(),
		current_setting('lock_timeout'),
		current_setting('statement_timeout'),
		current_setting('idle_in_transaction_session_timeout')`).Scan(&pid1, &lockT, &stmtT, &idleT))
	if lockT != "120ms" || stmtT != "340ms" || idleT != "2500ms" {
		t.Fatalf("unexpected session timeouts: lock=%q stmt=%q idle=%q", lockT, stmtT, idleT)
	}

	sql(t, owner, "GRANT TEMP ON DATABASE target TO target_app")
	defer sqlCleanup(t, owner, "REVOKE TEMP ON DATABASE target FROM target_app")

	if err := pool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("second connection with widened privilege got %T, want ErrTarget", err)
	}

	otherCfg := cfg
	otherCfg.WriteLockTimeoutMillis = 410
	otherCfg.WriteStatementTimeoutMillis = 510
	freshPool, err := postgres.NewPool(ctx, "target", otherCfg)
	check(t, err)
	defer freshPool.Close()
	if err := freshPool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("new pool with widened privilege got %v, want ErrTarget", err)
	}

	sql(t, owner, "REVOKE TEMP ON DATABASE target FROM target_app")
	check(t, freshPool.Ping(ctx))
	conn2, err := pool.Acquire(ctx)
	check(t, err)
	defer conn2.Release()
	var pid2 int32
	check(t, conn2.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid2))
	if pid2 == pid1 {
		t.Fatalf("expected second distinct backend connection while conn1 held, got same pid %d", pid1)
	}

	conn2.Release()
	assertWriteTimeouts := func(t *testing.T, p *pgxpool.Pool, wantLock, wantStmt string) {
		t.Helper()
		var lock, stmt, isolation string
		budget := postgres.DefaultWriteBudget()
		budget.AcquireTimeout = time.Second
		db := budget.Operation(postgres.Observer{Pool: p})
		_, err := db.Write(ctx, nil,
			func(wctx context.Context, tx pgx.Tx) (struct{}, postgres.Decision, error) {
				err := tx.QueryRow(wctx, `SELECT current_setting('lock_timeout'), current_setting('statement_timeout'),
					current_setting('transaction_isolation')`).Scan(&lock, &stmt, &isolation)
				return struct{}{}, postgres.CommitChanges, err
			})
		check(t, err)
		if isolation != "read committed" {
			t.Fatalf("write isolation = %q, want read committed", isolation)
		}
		if lock != wantLock || stmt != wantStmt {
			t.Fatalf("write timeouts: lock=%q stmt=%q, want %s / %s", lock, stmt, wantLock, wantStmt)
		}
	}

	t.Run("independent_pools", func(t *testing.T) {
		assertWriteTimeouts(t, pool, "820ms", "930ms")
		assertWriteTimeouts(t, freshPool, "410ms", "510ms")
		if got := pool.Stat().AcquiredConns(); got != 1 {
			t.Fatalf("write left %d connections acquired, want only conn1", got)
		}
	})
	t.Run("outside_platform_pool_uses_defaults", func(t *testing.T) {
		config, err := pgxpool.ParseConfig(c.DSN("target_app"))
		check(t, err)
		config.MaxConns = 1
		config.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
		config.ConnConfig.RuntimeParams["lock_timeout"] = "200ms"
		config.ConnConfig.RuntimeParams["statement_timeout"] = "2s"
		rawPool, err := pgxpool.NewWithConfig(ctx, config)
		check(t, err)
		defer rawPool.Close()
		assertWriteTimeouts(t, rawPool, "650ms", "750ms")
		var restored bool
		check(t, rawPool.QueryRow(ctx, `SELECT current_setting('transaction_isolation') = 'repeatable read'
			AND current_setting('lock_timeout') = '200ms' AND current_setting('statement_timeout') = '2s'`).Scan(&restored))
		if !restored {
			t.Fatal("write settings leaked into the next operation")
		}
	})
	t.Run("closing_pool_preserves_borrowed_session", func(t *testing.T) {
		closeCtx, cancel := context.WithCancel(ctx)
		cancel()
		if err := postgres.ClosePool(closeCtx, pool); !errors.Is(err, context.Canceled) {
			t.Fatalf("ClosePool with a borrowed connection = %v, want context.Canceled", err)
		}
		var pid int32
		check(t, conn1.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
		if pid != pid1 {
			t.Fatal("borrowed session changed during shutdown")
		}
	})
}

func testPoolPrimaryWriteRequirements(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "writecheck", "app,worker")
	admin := connect(t, c.AdminDSN("writecheck"))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	app := openPool(t, c, "writecheck_app")
	worker := openPool(t, c, "writecheck_worker")
	sql(t, admin, "ALTER DATABASE writecheck SET default_transaction_read_only = on")
	defer sqlCleanup(t, admin, "ALTER DATABASE writecheck RESET default_transaction_read_only")
	for _, pool := range []*pgxpool.Pool{app, worker} {
		pool.Reset()
		if err := pool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("writer reconnect to read-only primary got %T, want ErrTarget", err)
		}
	}
	cfg := c.Config("writecheck_migrator")
	cfg.MaxConns = 1
	cfg.IdleInTxTimeoutMillis = 3500
	migrator, err := postgres.NewMigrationPool(ctx, "writecheck", cfg)
	check(t, err)
	defer migrator.Close()
	if err := migrator.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("migrator on read-only primary got %T, want ErrTarget", err)
	}
	sql(t, admin, "ALTER DATABASE writecheck RESET default_transaction_read_only")
	check(t, app.Ping(ctx))
	check(t, worker.Ping(ctx))
	check(t, migrator.Ping(ctx))
	var idle string
	check(t, migrator.QueryRow(ctx, "SHOW idle_in_transaction_session_timeout").Scan(&idle))
	if idle != "3500ms" {
		t.Fatalf("migrator idle transaction timeout = %q, want 3500ms", idle)
	}
	migrator.Reset()
	if err := migrator.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("replacement migrator session got %T, want ErrTarget", err)
	}

	sql(t, admin, "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_is_in_recovery() FROM PUBLIC")
	app.Reset()
	err = app.Ping(ctx)
	sql(t, admin, "GRANT EXECUTE ON FUNCTION pg_catalog.pg_is_in_recovery() TO PUBLIC")
	if kind, cause := postgres.Classify(ctx, err); kind != postgres.Unavailable || cause != pgerrcode.InsufficientPrivilege {
		t.Fatalf("target query failure classified as %v/%s, want unavailable/42501", kind, cause)
	}
	check(t, app.Ping(ctx))
}

type task struct{}

func (task) Kind() string { return "test_task" }

func testRiverPrivileges(t *testing.T, c *pgtest.Cluster) {
	c.Provision(t, fixture+"/orders")
	api := openPool(t, c, "orders_app")
	workers := openPool(t, c, "orders_worker")
	client, err := river.NewClient(riverpgxv5.New(api), &river.Config{Schema: "app"})
	check(t, err)
	insert := func() error {
		return pgx.BeginFunc(t.Context(), api, func(tx pgx.Tx) error {
			_, err := client.InsertTx(t.Context(), tx, task{}, nil)
			return err
		})
	}
	check(t, insert())
	owner := connect(t, c.AdminDSN("orders"))
	for _, privilege := range []string{
		"USAGE ON SEQUENCE app.river_job_id_seq",
		"EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state)",
		"SELECT ON app.river_job",
		"UPDATE(kind) ON app.river_job",
	} {
		func() {
			sql(t, owner, "REVOKE "+privilege+" FROM orders_app")
			defer sqlCleanup(t, owner, "GRANT "+privilege+" TO orders_app")
			want := pgerrcode.InsufficientPrivilege
			if strings.HasPrefix(privilege, "EXECUTE") {
				want = pgerrcode.InvalidColumnReference
			}
			if err := insert(); state(err) != want {
				t.Fatalf("expected denied enqueue after revoking %s, got %s", privilege, state(err))
			}
		}()
		check(t, insert())
	}
	app := connect(t, c.DSN("orders_app"))
	for _, statement := range []string{
		"DELETE FROM app.river_job", "UPDATE app.river_job SET args='{}'", "UPDATE app.river_job SET state='scheduled'",
		"ALTER TABLE app.river_job ADD COLUMN extra int", "SELECT * FROM app.river_migration",
		"DELETE FROM app.river_queue", "SELECT * FROM migrations.goose_db_version",
	} {
		deny(t, app, statement)
	}
	worker := connect(t, c.DSN("orders_worker"))
	deny(t, worker, "UPDATE app.river_job SET args='{}'")
	deny(t, worker, "SELECT * FROM migrations.goose_db_version")
	deny(t, worker, "SELECT * FROM app.river_migration")
	assert(t, worker, "SELECT count(*)=5 AND bool_and(state='available') FROM app.river_job")
	assert(t, worker, "SELECT NOT has_table_privilege('app.river_job','MAINTAIN') AND to_regprocedure('app.river_job_notify()') IS NULL")
	deny(t, worker, "REINDEX TABLE app.river_job")
	maintenance, err := river.NewClient(riverpgxv5.New(workers), &river.Config{Schema: "app", ReindexerIndexNames: []string{}})
	check(t, err)
	check(t, pgx.BeginFunc(t.Context(), workers, func(tx pgx.Tx) error {
		_, err := maintenance.JobCancelTx(t.Context(), tx, 1)
		return err
	}))
	assert(t, app, "SELECT state='cancelled' FROM app.river_job WHERE id=1")
	check(t, pgx.BeginFunc(t.Context(), workers, func(tx pgx.Tx) error {
		_, err := maintenance.JobRetryTx(t.Context(), tx, 1)
		return err
	}))
	assert(t, app, "SELECT state='available' FROM app.river_job WHERE id=1")

	t.Run("migration_diagnostics", func(t *testing.T) {
		sql(t, owner, "REVOKE SELECT ON app.river_migration FROM orders_migrator")
		migration(t, c.Migration(t, fixture+"/orders", "orders"), "migration_failed stage=river sqlstate=42501")
		sql(t, owner, "GRANT SELECT ON app.river_migration TO orders_migrator")
		sql(t, owner, "ALTER TABLE app.order_draft RENAME TO missing")
		migration(t, c.Migration(t, fixture+"/orders", "orders"), `migration_postconditions check=Base.VerifySQL cause="query failed" sqlstate=42P01`)
		sql(t, owner, "REVOKE EXECUTE ON FUNCTION pg_advisory_unlock(bigint) FROM PUBLIC")
		migration(t, c.Migration(t, fixture+"/orders", "orders"), `migration_postconditions check=Base.VerifySQL cause="query failed" sqlstate=42P01 cleanup=migration_session`)
		sql(t, owner, "GRANT EXECUTE ON FUNCTION pg_advisory_unlock(bigint) TO PUBLIC")
		sql(t, owner, "ALTER TABLE app.missing RENAME TO order_draft")
		migration(t, c.Migration(t, fixture+"/orders", "orders"), "applied=0")
	})
}
