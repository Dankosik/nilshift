//go:build integration

package estimates_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/estimates"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func open(t *testing.T, cfg postgres.Config, tracer pgx.QueryTracer) (estimates.Service, *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "estimates", cfg)
	check(t, err)
	if tracer != nil {
		traced := pool.Config()
		pool.Close()
		traced.ConnConfig.Tracer = tracer
		pool, err = pgxpool.NewWithConfig(ctx, traced)
		check(t, err)
	}
	t.Cleanup(pool.Close)
	service, life, err := proc.Open(ctx, time.Second, func(startup context.Context, scope *proc.Scope) (estimates.Service, error) {
		s, checks, err := estimates.Attach(scope, pool, 2000)
		if err != nil {
			return estimates.Service{}, err
		}
		if err := scope.Require(checks.Access); err != nil {
			return estimates.Service{}, err
		}
		return s, checks.Schema(startup)
	})
	check(t, err)
	t.Cleanup(func() {
		life.Stop()
		cleanup, stop := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer stop()
		check(t, life.Close(cleanup))
	})
	return service, pool
}

func seed(t *testing.T, control *pgx.Conn) (estimates.Employee, estimates.Review) {
	t.Helper()
	employee := estimates.Employee{TenantID: uuid.New().String(), ID: uuid.New().String()}
	return employee, seedReview(t, control, employee)
}

func seedReview(t *testing.T, control *pgx.Conn, employee estimates.Employee) estimates.Review {
	t.Helper()
	review := estimates.Review{EstimateID: uuid.New().String(), Revision: 3}
	_, err := control.Exec(t.Context(), `WITH created AS (
  INSERT INTO app.estimates(tenant_id,id,revision,amount_minor) VALUES($1,$2,3,72500)
  RETURNING tenant_id,id)
  INSERT INTO app.estimate_access(tenant_id,estimate_id,employee_id,can_approve)
  SELECT tenant_id,id,$3,true FROM created`, employee.TenantID, review.EstimateID, employee.ID)
	check(t, err)
	return review
}

func pending(t *testing.T, control *pgx.Conn, employee estimates.Employee, review estimates.Review, key string) (int64, int64) {
	t.Helper()
	var number, job int64
	var approvals, jobs int
	err := control.QueryRow(t.Context(), `SELECT a.number, j.id,
  (SELECT count(*) FROM app.estimate_approvals WHERE tenant_id=$1),
  (SELECT count(*) FROM app.river_job WHERE args->>'number'=a.number::text)
  FROM app.estimate_approvals a JOIN app.river_job j ON j.args=jsonb_build_object('number',a.number)
  WHERE a.tenant_id=$1 AND a.employee_id=$2 AND a.request_key=$3 AND a.estimate_id=$4
   AND a.revision=3 AND a.amount_minor=72500
   AND j.kind='estimate_approved_v1' AND j.queue='notices' AND j.state='available' AND j.attempt=0`,
		employee.TenantID, employee.ID, key, review.EstimateID).Scan(&number, &job, &approvals, &jobs)
	check(t, err)
	if approvals != 1 || jobs != 1 || number <= 0 || job <= 0 {
		t.Fatalf("approval %d (%d rows), job %d (%d rows)", number, approvals, job, jobs)
	}
	t.Logf("approval=%d revision=3 amount=72500 job=%d estimate_approved_v1 notices available attempt=0", number, job)
	return number, job
}

func TestApproval(t *testing.T) {
	db := postgrestest.Start(t, "../cmd/migrate")
	control := db.MigratorConn(t)
	service, pool := open(t, db.App, nil)
	t.Run("approval and read", func(t *testing.T) {
		cfg := db.App
		cfg.MaxConns = 1
		service, single := open(t, cfg, nil)
		employee, review := seed(t, control)
		key := uuid.New().String()
		ctx := t.Context()
		_, err := control.Exec(ctx, "REVOKE INSERT (args) ON app.river_job FROM estimates_app")
		check(t, err)
		failed, err := service.Approve(ctx, employee, key, review)
		if !errors.Is(err, command.ErrEffectFailed) || !postgres.IsInsufficientPrivilege(err) || failed != (estimates.Confirmation{}) {
			t.Fatalf("enqueue failure = %+v, %v", failed, err)
		}
		var empty bool
		check(t, control.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.estimate_approvals)
   AND NOT EXISTS(SELECT FROM app.river_job)`).Scan(&empty))
		if !empty {
			t.Fatal("failed enqueue left an approval or a job")
		}
		_, err = control.Exec(ctx, "GRANT INSERT (args) ON app.river_job TO estimates_app")
		check(t, err)
		before := single.Stat().AcquireCount()
		confirmed, err := service.Approve(ctx, employee, key, review)
		check(t, err)
		if got := single.Stat().AcquireCount() - before; got != 1 {
			t.Fatalf("approval acquired %d connections", got)
		}
		number, job := pending(t, control, employee, review, key)
		if confirmed != (estimates.Confirmation{Number: number, AmountMinor: 72500}) {
			t.Fatalf("confirmation = %+v", confirmed)
		}

		_, err = control.Exec(ctx, "REVOKE SELECT ON app.estimates FROM estimates_app")
		check(t, err)
		recovered, failedCard, readErr := estimates.ApproveAndReadWithinRetention(ctx, service, employee, key, review)
		_, err = control.Exec(ctx, "GRANT SELECT ON app.estimates TO estimates_app")
		check(t, err)
		if !postgres.IsInsufficientPrivilege(readErr) || failedCard != (estimates.Card{}) ||
			recovered != (estimates.Confirmation{Number: number, AmountMinor: 72500, Replayed: true}) {
			t.Fatalf("failed read lost confirmation %d: %+v, %+v, %v", number, recovered, failedCard, readErr)
		}
		card, err := service.Current(ctx, employee, review.EstimateID)
		check(t, err)
		if card != (estimates.Card{EstimateID: review.EstimateID, Revision: 3, AmountMinor: 72500, Approved: true}) {
			t.Fatalf("read resumed after confirmation %d: %+v", confirmed.Number, card)
		}
		_, err = control.Exec(ctx, "UPDATE app.estimates SET amount_minor=61000 WHERE tenant_id=$1", employee.TenantID)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.CheckViolation {
			t.Fatalf("price change without revision: %v", err)
		}
		_, err = control.Exec(ctx, "UPDATE app.estimates SET revision=4,amount_minor=61000 WHERE tenant_id=$1", employee.TenantID)
		check(t, err)
		before = single.Stat().AcquireCount()
		replay, err := service.Approve(ctx, employee, key, review)
		check(t, err)
		if got := single.Stat().AcquireCount() - before; got != 1 {
			t.Fatalf("replay acquired %d connections", got)
		}
		confirmed.Replayed = true
		if replay != confirmed {
			t.Fatalf("old approval = %+v, want %+v", replay, confirmed)
		}
		changed := estimates.Review{EstimateID: review.EstimateID, Revision: 4}
		if got, err := service.Approve(ctx, employee, key, changed); !errors.Is(err, idempotency.ErrMismatch) || got != (estimates.Confirmation{}) {
			t.Fatalf("changed replay = %+v, %v", got, err)
		}
		if got, err := service.Approve(ctx, employee, uuid.New().String(), review); !errors.Is(err, estimates.ErrRevision) || got != (estimates.Confirmation{}) {
			t.Fatalf("stale review = %+v, %v", got, err)
		}
		for _, outsider := range []estimates.Employee{
			{TenantID: employee.TenantID, ID: uuid.New().String()},
			{TenantID: uuid.New().String(), ID: employee.ID},
		} {
			if got, err := service.Approve(ctx, outsider, key, review); !errors.Is(err, command.ErrDenied) || got != (estimates.Confirmation{}) {
				t.Fatalf("outsider approval = %+v, %v", got, err)
			}
			if got, err := service.Current(ctx, outsider, review.EstimateID); !errors.Is(err, command.ErrDenied) || got != (estimates.Card{}) {
				t.Fatalf("outsider card = %+v, %v", got, err)
			}
		}
		_, err = control.Exec(ctx, "UPDATE app.estimate_access SET can_approve=false WHERE tenant_id=$1", employee.TenantID)
		check(t, err)
		card, err = service.Current(ctx, employee, review.EstimateID)
		check(t, err)
		if card != (estimates.Card{EstimateID: review.EstimateID, Revision: 4, AmountMinor: 61000}) {
			t.Fatalf("read-only card = %+v", card)
		}
		for _, input := range []estimates.Review{review, changed} {
			if got, err := service.Approve(ctx, employee, key, input); !errors.Is(err, command.ErrDenied) || got != (estimates.Confirmation{}) {
				t.Fatalf("hidden approval = %+v, %v", got, err)
			}
		}
		if got, err := service.Approve(ctx, employee, uuid.New().String(), changed); !errors.Is(err, command.ErrDenied) || got != (estimates.Confirmation{}) {
			t.Fatalf("read-only approval = %+v, %v", got, err)
		}
		if n, j := pending(t, control, employee, review, key); n != number || j != job {
			t.Fatal("approval or notice was replaced")
		}
	})

	for _, tc := range []struct {
		name string
		want error
	}{
		{"substitution with access", idempotency.ErrMismatch},
		{"substitution after revocation", command.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			employee, original := seed(t, control)
			substitute := seedReview(t, control, employee)
			key := uuid.New().String()
			ctx := t.Context()
			contender, _ := open(t, db.App, beforeBegin(func() {
				winner, err := service.Approve(ctx, employee, key, original)
				check(t, err)
				if winner.Replayed {
					t.Fatal("expected a fresh approval after the contender's lookup")
				}
				if tc.want == command.ErrDenied {
					_, err = control.Exec(ctx, `UPDATE app.estimate_access SET can_approve=false
						WHERE tenant_id=$1 AND estimate_id=$2`, employee.TenantID, original.EstimateID)
					check(t, err)
				}
			}))
			for _, attempt := range []estimates.Service{contender, service} {
				got, err := attempt.Approve(ctx, employee, key, substitute)
				if got != (estimates.Confirmation{}) || !errors.Is(err, tc.want) {
					t.Fatalf("substitution = %+v, %v, want %v", got, err, tc.want)
				}
			}
			pending(t, control, employee, original, key)
		})
	}

	for _, name := range []string{"same key", "distinct keys"} {
		t.Run(name, func(t *testing.T) {
			employee, review := seed(t, control)
			key := uuid.New().String()
			keys := [2]string{key, key}
			if name == "distinct keys" {
				keys[1] = uuid.New().String()
			}
			var results [2]estimates.Confirmation
			var errs [2]error
			check(t, postgrestest.PrepareWriters(t.Context(), pool, 2))
			check(t, postgrestest.ConcurrentWrites(t.Context(), control, pgx.Identifier{"app", "estimate_approvals"}, 2, func(ctx context.Context, i int) error {
				results[i], errs[i] = service.Approve(ctx, employee, keys[i], review)
				return nil
			}))
			winner := 0
			if errs[0] != nil || results[0].Replayed {
				winner = 1
			}
			number, _ := pending(t, control, employee, review, keys[winner])
			want := estimates.Confirmation{Number: number, AmountMinor: 72500}
			if results[winner] != want || errs[winner] != nil {
				t.Fatalf("winning approval = %+v, %v", results, errs)
			}
			loser := 1 - winner
			if keys[0] == keys[1] {
				want.Replayed = true
				if results[loser] != want || errs[loser] != nil {
					t.Fatalf("losing replay = %+v, %v", results, errs)
				}
			} else if results[loser] != (estimates.Confirmation{}) || !errors.Is(errs[loser], estimates.ErrRevision) {
				t.Fatalf("competing approval = %+v, %v", results, errs)
			}
		})
	}

	t.Run("caller transaction", func(t *testing.T) {
		employee, review := seed(t, control)
		cfg := db.App
		cfg.MaxConns = 1
		reader, single := open(t, cfg, nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		tx, err := single.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		check(t, err)
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		card, err := estimates.CurrentTx(ctx, tx, employee, review.EstimateID)
		check(t, err)
		if card != (estimates.Card{EstimateID: review.EstimateID, Revision: 3, AmountMinor: 72500}) {
			t.Fatalf("transaction card = %+v", card)
		}
		_, err = control.Exec(ctx, "UPDATE app.estimates SET revision=4,amount_minor=61000 WHERE tenant_id=$1", employee.TenantID)
		check(t, err)
		still, err := estimates.CurrentTx(ctx, tx, employee, review.EstimateID)
		check(t, err)
		if still != card {
			t.Fatalf("transaction lost its snapshot: %+v", still)
		}
		check(t, tx.Rollback(ctx))
		latest, err := reader.Current(ctx, employee, review.EstimateID)
		check(t, err)
		if latest.Revision != 4 || latest.AmountMinor != 61000 {
			t.Fatalf("fresh card = %+v", latest)
		}
	})

	t.Run("host stages approval", func(t *testing.T) {
		employee, review := seed(t, control)
		key := uuid.New().String()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cfg := db.App
		cfg.MaxConns = 1
		host, err := postgres.NewPool(ctx, "estimates", cfg)
		check(t, err)
		defer host.Close()
		check(t, postgres.CheckWriteAccess(ctx, host, enqueue.InsertAccess))
		jobs, err := enqueue.NewInserter()
		check(t, err)
		assertPair := func(q idempotency.RowQuerier, phase string, number int64, want int) {
			t.Helper()
			var approvals, notices int
			check(t, q.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM app.estimate_approvals WHERE tenant_id=$1 AND request_key=$2),
				(SELECT count(*) FROM app.river_job WHERE args=jsonb_build_object('number',$3::bigint))`,
				employee.TenantID, key, number).Scan(&approvals, &notices))
			t.Logf("%s number=%d approvals=%d notices=%d", phase, number, approvals, notices)
			if approvals != want || notices != want {
				t.Fatalf("%s expected %d approval and notice", phase, want)
			}
		}
		stage := func(commit bool) {
			t.Helper()
			tx, err := host.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			first, err := estimates.StageApproval(ctx, tx, jobs, employee, key, review)
			check(t, err)
			second, err := estimates.StageApproval(ctx, tx, jobs, employee, key, review)
			check(t, err)
			if first.Number <= 0 || !first.Inserted || second != (estimates.StagedApproval{Number: first.Number}) {
				t.Fatalf("staging twice = %+v, %+v", first, second)
			}
			assertPair(tx, "inside transaction", first.Number, 1)
			assertPair(control, "outside transaction", first.Number, 0)
			if !commit {
				check(t, postgres.Rollback(ctx, tx))
				assertPair(control, "after rollback", first.Number, 0)
				return
			}
			check(t, postgres.Commit(ctx, tx))
			assertPair(control, "after commit", first.Number, 1)
		}
		stage(false)
		stage(true)
		number, job := pending(t, control, employee, review, key)
		replay, err := service.Approve(ctx, employee, key, review)
		check(t, err)
		if replay != (estimates.Confirmation{Number: number, AmountMinor: 72500, Replayed: true}) {
			t.Fatalf("host commit recovery = %+v", replay)
		}
		substitute := seedReview(t, control, employee)
		_, err = control.Exec(ctx, `UPDATE app.estimate_access SET can_approve=false
			WHERE tenant_id=$1 AND estimate_id=$2`, employee.TenantID, review.EstimateID)
		check(t, err)
		err = postgres.TransactWithWriteTimeouts(ctx, host, func(tx pgx.Tx) error {
			got, err := estimates.StageApproval(ctx, tx, jobs, employee, key, substitute)
			if got != (estimates.StagedApproval{}) {
				t.Fatalf("staging exposed hidden approval %+v", got)
			}
			return err
		})
		if !errors.Is(err, command.ErrDenied) {
			t.Fatalf("hidden approval = %v", err)
		}
		if n, j := pending(t, control, employee, review, key); n != number || j != job {
			t.Fatal("host recovery replaced the approval or notice")
		}
	})

	t.Run("host enqueue failure", func(t *testing.T) {
		employee, first := seed(t, control)
		second := seedReview(t, control, employee)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		jobs, err := enqueue.NewInserter()
		check(t, err)
		var before int
		check(t, control.QueryRow(ctx, "SELECT count(*) FROM app.river_job").Scan(&before))
		err = postgres.TransactWithWriteTimeouts(ctx, pool, func(tx pgx.Tx) error {
			staged, err := estimates.StageApproval(ctx, tx, jobs, employee, uuid.New().String(), first)
			check(t, err)
			if !staged.Inserted {
				t.Fatal("missing first approval in host transaction")
			}
			_, err = control.Exec(ctx, "REVOKE INSERT (args) ON app.river_job FROM estimates_app")
			check(t, err)
			got, err := estimates.StageApproval(ctx, tx, jobs, employee, uuid.New().String(), second)
			if got != (estimates.StagedApproval{}) {
				t.Fatalf("failed notice returned %+v", got)
			}
			return err
		})
		_, restore := control.Exec(ctx, "GRANT INSERT (args) ON app.river_job TO estimates_app")
		check(t, restore)
		if !errors.Is(err, command.ErrEffectFailed) || !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("second notice failure = %v", err)
		}
		var approvals, notices int
		check(t, control.QueryRow(ctx, `SELECT count(*), (SELECT count(*) FROM app.river_job)
			FROM app.estimate_approvals WHERE tenant_id=$1`, employee.TenantID).Scan(&approvals, &notices))
		if approvals != 0 || notices != before {
			t.Fatalf("failed host transaction left %d approvals and %d notices", approvals, notices-before)
		}
	})

	t.Run("lost commit", func(t *testing.T) {
		employee, review := seed(t, control)
		key := uuid.New().String()
		gate := postgrestest.NewGate(t, db.App)
		writer, _ := open(t, gate.Config, beforeCommit(func(_ net.Conn) {
			for _, query := range []string{
				"SELECT FROM app.estimates WHERE tenant_id=$1 FOR UPDATE NOWAIT",
				"SELECT FROM app.estimate_access WHERE tenant_id=$1 FOR UPDATE NOWAIT",
			} {
				_, err := control.Exec(t.Context(), query, employee.TenantID)
				if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.LockNotAvailable {
					t.Errorf("missing lock before commit: %v", err)
				}
			}
			gate.Hold()
		}))
		ctx, cancel := context.WithCancel(t.Context())
		var waiting sync.WaitGroup
		var lost estimates.Confirmation
		var failure error
		waiting.Go(func() { lost, failure = writer.Approve(ctx, employee, key, review) })
		defer func() { cancel(); gate.Drop(); waiting.Wait() }()
		gate.Wait(t)
		number, job := pending(t, control, employee, review, key)
		gate.Drop()
		waiting.Wait()
		if !errors.Is(failure, postgres.ErrCommitUnknown) || lost != (estimates.Confirmation{}) {
			t.Fatalf("lost COMMIT = %+v, %v", lost, failure)
		}
		replay, err := service.Approve(t.Context(), employee, key, review)
		check(t, err)
		if replay != (estimates.Confirmation{Number: number, AmountMinor: 72500, Replayed: true}) {
			t.Fatalf("recovered = %+v", replay)
		}
		if n, j := pending(t, control, employee, review, key); n != number || j != job {
			t.Fatal("recovery replaced the original approval or job")
		}
	})

	t.Run("automatic recovery", func(t *testing.T) {
		employee, review := seed(t, control)
		key := uuid.New().String()
		gate := postgrestest.NewGate(t, db.App)
		first := make(chan net.Conn, 1)
		writer, retryPool := open(t, gate.Config, beforeCommit(func(conn net.Conn) {
			first <- conn
			gate.Hold()
		}))
		check(t, postgrestest.PrepareWriters(t.Context(), retryPool, 2))
		ctx, cancel := context.WithCancel(t.Context())
		var waiting sync.WaitGroup
		var confirmed estimates.Confirmation
		var card estimates.Card
		var err error
		waiting.Go(func() {
			confirmed, card, err = estimates.ApproveAndReadWithinRetention(ctx, writer, employee, key, review)
		})
		defer func() { cancel(); gate.Drop(); waiting.Wait() }()
		gate.Wait(t)
		number, job := pending(t, control, employee, review, key)
		conn := <-first
		check(t, conn.Close())
		gate.Release()
		waiting.Wait()
		check(t, err)
		if confirmed != (estimates.Confirmation{Number: number, AmountMinor: 72500, Replayed: true}) ||
			card != (estimates.Card{EstimateID: review.EstimateID, Revision: 3, AmountMinor: 72500, Approved: true}) {
			t.Fatalf("automatic recovery returned %+v, %+v", confirmed, card)
		}
		if n, j := pending(t, control, employee, review, key); n != number || j != job {
			t.Fatal("automatic recovery replaced the original approval or job")
		}
	})
}

type beforeBegin func()

func (f beforeBegin) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(q.SQL, "BEGIN") {
		f()
	}
	return ctx
}

func (beforeBegin) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type beforeCommit func(net.Conn)

func (f beforeCommit) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(q.SQL, "commit") {
		f(conn.PgConn().Conn())
	}
	return ctx
}

func (beforeCommit) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
