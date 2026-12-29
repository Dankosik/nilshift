//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payments "example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func TestPaymentDecisions(t *testing.T) {
	for _, mode := range []string{"local", "events"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			cluster := pgtest.Start(t)
			cluster.Prepare(t, "payments", "app,worker")
			opts := payments.LocalMigrations()
			onSettled := &payworker.SettlementRecorder{}
			wantPublications := 0
			if mode == "events" {
				opts = payments.EventsMigrations()
				var err error
				onSettled, err = outcome.NewSettlementRecorder()
				check(t, err)
				wantPublications = 1
			}
			opts.Config = cluster.Config("payments_migrator")
			_, err := migrate.Run(ctx, opts)
			check(t, err)
			db := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
			_, err = db.Exec(ctx, `ALTER TABLE app.payments ADD CONSTRAINT decision_clock
				CHECK (finalized_at IS NULL OR finalized_at >= statement_timestamp())`)
			check(t, err)
			cfg := cluster.Config("payments_worker")
			cfg.LockTimeoutMillis, cfg.StatementTimeoutMillis = 3000, 4000
			pool := openWorkerPool(t, "payments", cfg)
			t.Run("missing_recorder", func(t *testing.T) {
				id, _ := seedDispatched(t, db)
				assertIncompleteSettlement(t, db, pool, id, nil, jobs.ErrRegistry)
			})
			t.Run("noncanonical_payment_id", func(t *testing.T) {
				id, _ := seedDispatched(t, db)
				assertIncompleteSettlement(t, db, pool, strings.ReplaceAll(id, "-", ""), onSettled, payworker.ErrInvalidReply)
			})
			t.Run("changed_decline_code", func(t *testing.T) {
				id, _ := seedDispatched(t, db)
				decline := func(code string) payworker.Decision {
					t.Helper()
					result := payworker.ChargeResult{
						Status: payworker.StatusDeclined, ProviderName: "stub", ProviderChargeID: "ref_1", DeclineCode: code,
					}
					var decision payworker.Decision
					check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
						var err error
						decision, err = payworker.ApplyInquiryTx(ctx, tx, id, result, onSettled)
						return err
					}))
					return decision
				}
				first := decline("insufficient_funds")
				if first.Kind != payworker.DecisionApplied || first.EventID == "" {
					t.Fatalf("initial decline = %+v", first)
				}
				if same := decline("insufficient_funds"); same.Kind != payworker.DecisionAlreadyApplied || same.EventID != first.EventID {
					t.Fatalf("repeated decline = %+v, want original event %s", same, first.EventID)
				}
				if changed := decline("expired_card"); changed.Kind != payworker.DecisionConflict || changed.EventID != first.EventID {
					t.Fatalf("changed decline = %+v, want conflict with event %s", changed, first.EventID)
				}
				var preserved bool
				check(t, db.QueryRow(ctx, `SELECT p.decline_code='insufficient_funds' AND f.decline_code=p.decline_code
					AND d.decline_code='expired_card' AND d.outcome_event_id=f.event_id
					FROM app.payments p JOIN app.payment_facts f USING (payment_id)
					JOIN app.payment_disputes d USING (payment_id)
					WHERE p.payment_id=$1 AND p.outcome_event_id=$2 AND f.event_id=$2`, id, first.EventID).Scan(&preserved))
				if !preserved {
					t.Fatal("conflicting decline did not preserve the original payment and fact")
				}
			})
			t.Run("dispute_during_targeted_claim", func(t *testing.T) {
				id, _ := seedDispatched(t, db)
				tx, err := pool.Begin(ctx)
				check(t, err)
				defer func() { _ = postgres.Rollback(ctx, tx) }()
				_, err = payworker.ApplyInquiryTx(ctx, tx, id, payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stub"}, onSettled)
				check(t, err)
				target := &river.Job[payenqueue.ReconcileArgs]{Args: payenqueue.ReconcileArgs{PaymentID: id}}
				done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error {
					return payworker.Reconcile(ctx, pool, target, onSettled, func(context.Context, payworker.Inquiry) (payworker.Observation[string], bool, error) {
						return payworker.Observation[string]{}, false, errors.New("unexpected inquiry")
					}, func(context.Context, pgx.Tx, string) error { return errors.New("unexpected proof") })
				})
				defer func() { _ = stop() }()
				awaitSQLOrDone(t, ctx, db, done, wait, 2*time.Second, 10*time.Millisecond,
					"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1::int=ANY(pg_blocking_pids(pid)))", tx.Conn().PgConn().PID())
				check(t, tx.Commit(ctx))
				check(t, wait())
				var inquiries int
				check(t, db.QueryRow(ctx, "SELECT inquiry_count FROM app.payments WHERE payment_id=$1", id).Scan(&inquiries))
				if inquiries != 1 {
					t.Fatalf("disputed payment received %d inquiries, want only the original", inquiries)
				}
			})
			if mode == "events" {
				t.Run("without_publication", func(t *testing.T) {
					id, _ := seedDispatched(t, db)
					assertIncompleteSettlement(t, db, pool, id, &payworker.SettlementRecorder{}, jobs.ErrRegistry)
				})
			}
			t.Run("concurrent_dispatch", func(t *testing.T) {
				id, jobID := seedPending(t, db)
				gw := newStubGateway()
				result := payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1"}
				gw.chargeFn = func(payworker.ChargeRequest) (payworker.ChargeResult, error) { return result, nil }
				gw.statusFn = func(context.Context, payworker.Inquiry) (payworker.ChargeResult, bool, error) {
					return result, true, nil
				}
				worker := payworker.Worker{Pool: pool, Gateway: gw, Recorder: onSettled}
				job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID}, Args: payenqueue.Args{PaymentID: id}}
				attempt := func(ctx context.Context) error { return worker.Work(ctx, job) }

				lock, err := db.Begin(ctx)
				check(t, err)
				defer func() { _ = postgres.Rollback(ctx, lock) }()
				_, err = lock.Exec(ctx, "LOCK TABLE app.payments IN EXCLUSIVE MODE")
				check(t, err)
				_, first, _ := startBackground(t, ctx, attempt)
				_, second, _ := startBackground(t, ctx, attempt)
				pgtest.AwaitSQL(t, db, 2*time.Second, 10*time.Millisecond, `SELECT count(DISTINCT pid)=2
					FROM pg_locks WHERE relation='app.payments'::regclass AND NOT granted
					AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`)
				check(t, lock.Commit(ctx))
				check(t, first())
				check(t, second())
				if charges, inquiries := gw.counts(id); charges != 1 || inquiries != 0 {
					t.Fatalf("concurrent attempts made %d charges and %d inquiries, want 1 and 0", charges, inquiries)
				}
			})
			t.Run("interrupted_provider_calls", func(t *testing.T) {
				id, jobID := seedPending(t, db)
				gw := newStubGateway()
				worker := payworker.Worker{Pool: pool, Gateway: gw, Recorder: onSettled}
				job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID}, Args: payenqueue.Args{PaymentID: id}}
				for _, step := range []string{"charge", "inquiry", "reconcile"} {
					call, cancel := context.WithCancelCause(ctx)
					gw.chargeFn = func(payworker.ChargeRequest) (payworker.ChargeResult, error) {
						cancel(errors.New("stopping"))
						return payworker.ChargeResult{}, context.Cause(call)
					}
					gw.statusFn = func(context.Context, payworker.Inquiry) (payworker.ChargeResult, bool, error) {
						cancel(errors.New("stopping"))
						return payworker.ChargeResult{}, false, call.Err()
					}
					var got error
					if step == "reconcile" {
						target := &river.Job[payenqueue.ReconcileArgs]{Args: payenqueue.ReconcileArgs{PaymentID: id}}
						got = payworker.Reconcile(call, pool, target, onSettled, func(ctx context.Context, q payworker.Inquiry) (payworker.Observation[string], bool, error) {
							_, _, err := gw.Status(ctx, q)
							return payworker.Observation[string]{}, false, err
						}, func(context.Context, pgx.Tx, string) error {
							t.Fatal("verified an interrupted inquiry")
							return nil
						})
					} else {
						got = worker.Work(call, job)
					}
					cancel(nil)
					if !errors.Is(got, context.Canceled) {
						t.Errorf("%s interruption: %v", step, got)
					}
				}
				if charges, inquiries := gw.counts(id); charges != 1 || inquiries != 2 {
					t.Fatalf("charges=%d inquiries=%d", charges, inquiries)
				}
			})
			t.Run("settlement_survives_interrupted_job_completion", func(t *testing.T) {
				id, jobID := seedDispatched(t, db)
				gw := newStubGateway()
				gw.statusFn = func(context.Context, payworker.Inquiry) (payworker.ChargeResult, bool, error) {
					return payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1"}, true, nil
				}
				worker := payworker.Worker{Pool: pool, Gateway: gw, Recorder: onSettled}
				job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID, State: rivertype.JobStateScheduled}, Args: payenqueue.Args{PaymentID: id}}
				check(t, worker.Work(ctx, job))
				check(t, worker.Work(ctx, job))
				var settled bool
				check(t, db.QueryRow(ctx, `SELECT p.status='succeeded' AND p.dispatch_count=1 AND p.inquiry_count=1
					AND j.state='scheduled' AND p.outcome_event_id=f.event_id
					AND p.finalized_at>=p.created_at AND f.decided_at=p.finalized_at
					AND (SELECT count(*) FROM app.river_job WHERE kind='publish_event' AND args->>'event_id'=f.event_id::text)=$2
					FROM app.payments p JOIN app.payment_facts f USING(payment_id)
					JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, id, wantPublications).Scan(&settled))
				if charges, inquiries := gw.counts(id); !settled || charges != 0 || inquiries != 1 {
					t.Fatalf("settled=%t charges=%d inquiries=%d", settled, charges, inquiries)
				}
			})
			t.Run("review_during_failed_inquiry", func(t *testing.T) {
				id, jobID := seedDispatched(t, db)
				gw := newStubGateway()
				gw.statusFn = func(ctx context.Context, q payworker.Inquiry) (payworker.ChargeResult, bool, error) {
					_, err := db.Exec(ctx, "UPDATE app.payments SET last_error_code='payment_review' WHERE payment_id=$1", q.PaymentID)
					check(t, err)
					return payworker.ChargeResult{}, false, errors.New("provider unavailable")
				}
				worker := payworker.Worker{Pool: pool, Gateway: gw, Recorder: onSettled}
				job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID + 1}, Args: payenqueue.Args{PaymentID: id}}
				if err := worker.Work(ctx, job); !errors.Is(err, payworker.ErrUnconfirmed) {
					t.Fatalf("failed inquiry returned %v", err)
				}
				var recorded bool
				check(t, db.QueryRow(ctx, `SELECT inquiry_count=1 AND last_error_code='payment_review' AND river_job_id=$2
					FROM app.payments WHERE payment_id=$1`, id, jobID).Scan(&recorded))
				if !recorded {
					t.Fatal("late inquiry lost its count or displaced the review")
				}
			})
			for _, winner := range []string{payworker.EvidenceProviderDirect, payworker.EvidenceProviderInquiry} {
				t.Run(winner, func(t *testing.T) {
					id, jobID := seedDispatched(t, db)
					raceDecisions(t, db, pool, id, jobID, winner, onSettled, wantPublications)
				})
			}
			for _, late := range []payworker.ChargeResult{
				{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1"},
				{Status: payworker.StatusInsufficient},
			} {
				t.Run("dispute_before_"+string(late.Status), func(t *testing.T) {
					id, jobID := seedDispatched(t, db)
					holdInFlightInquiry(t, db, pool, id, jobID, onSettled, late)
				})
			}
		})
	}
}

func assertIncompleteSettlement(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, id string, onSettled *payworker.SettlementRecorder, wantErr error) {
	t.Helper()
	ctx := t.Context()
	res := payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1"}
	var decision payworker.Decision
	err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		var err error
		decision, err = payworker.ApplyInquiryTx(ctx, tx, id, res, onSettled)
		return err
	})
	if !errors.Is(err, wantErr) || decision.EventID != "" {
		t.Fatalf("incomplete settlement returned decision=%+v err=%v, want no event and %v", decision, err, wantErr)
	}
	var intact bool
	check(t, db.QueryRow(ctx, `SELECT status='uncertain' AND outcome_event_id IS NULL AND inquiry_count=0
		AND NOT EXISTS (SELECT FROM app.payment_facts WHERE payment_id=$1)
		FROM app.payments WHERE payment_id=$1`, id).Scan(&intact))
	if !intact {
		t.Fatal("incomplete settlement left a partial update")
	}
}

func seedDispatched(t *testing.T, db *pgx.Conn) (string, int64) {
	t.Helper()
	id, jobID := seedPending(t, db)
	_, err := db.Exec(t.Context(), `UPDATE app.payments SET status='uncertain', dispatch_count=1,
		uncertain_since=now() WHERE payment_id=$1`, id)
	check(t, err)
	return id, jobID
}

func seedPending(t *testing.T, db *pgx.Conn) (string, int64) {
	t.Helper()
	id := uuid.NewV7().String()
	var jobID int64
	check(t, db.QueryRow(t.Context(), `WITH job AS (
		INSERT INTO app.river_job (kind,queue,args,state,scheduled_at,max_attempts)
		VALUES ('payment_settle_v1','payments',jsonb_build_object('payment_id',$1::uuid),'scheduled',now()+interval '1 hour',3)
		RETURNING id)
		INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
			 payment_token, pay_by, river_job_id)
		SELECT $1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 100,
			'USD', 'tok_test', now()+interval '5 minutes', id FROM job RETURNING river_job_id`, id).Scan(&jobID))
	return id, jobID
}

func raceDecisions(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, id string, jobID int64, winner string, onSettled *payworker.SettlementRecorder, wantPublications int) {
	t.Helper()
	ctx := t.Context()
	result := payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1"}
	apply := func(ctx context.Context, tx pgx.Tx, direct bool) (payworker.Decision, error) {
		if direct {
			return payworker.ApplyProviderResultForJobTx(ctx, tx, id, result, onSettled, jobID, payworker.DirectAttempt)
		}
		return payworker.ApplyInquiryTx(ctx, tx, id, result, onSettled)
	}
	contender, err := pool.Acquire(ctx)
	check(t, err)
	defer contender.Release()
	first, err := pool.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, first) }()
	direct := winner == payworker.EvidenceProviderDirect
	wantInquiryCount := 1
	if direct {
		wantInquiryCount = 0
	}
	decision, err := apply(ctx, first, direct)
	check(t, err)
	if decision.Kind != payworker.DecisionApplied || decision.EventID == "" {
		t.Fatalf("first decision = %+v", decision)
	}
	pid, waiting := first.Conn().PgConn().PID(), contender.Conn().PgConn().PID()
	var second payworker.Decision
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return pgx.BeginFunc(ctx, contender, func(tx pgx.Tx) error {
			var err error
			second, err = apply(ctx, tx, !direct)
			return err
		})
	})
	defer func() { _ = stop() }()
	awaitSQLOrDone(t, ctx, db, done, runErr, 2*time.Second, 10*time.Millisecond,
		"SELECT $1::int = ANY(pg_blocking_pids($2::int))", pid, waiting)
	check(t, first.Commit(ctx))
	check(t, runErr())
	if second.Kind != payworker.DecisionAlreadyApplied || second.EventID != decision.EventID {
		t.Fatalf("second decision = %+v, want original event %s", second, decision.EventID)
	}
	for _, inconclusive := range []payworker.ChargeResult{
		{Status: payworker.StatusInsufficient},
		{Status: payworker.StatusSucceeded},
		{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1", DeclineCode: "declined"},
	} {
		check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			late, err := payworker.ApplyProviderResultForJobTx(ctx, tx, id, inconclusive, onSettled, jobID, payworker.InquiryAttempt)
			if err != nil {
				return err
			}
			if late.Kind != payworker.DecisionStale || late.EventID != decision.EventID {
				t.Errorf("inconclusive reply after settlement = %+v, want stale with original event", late)
			}
			return late.JobResult()
		}))
	}
	var once bool
	check(t, db.QueryRow(ctx, `SELECT p.status='succeeded' AND p.outcome_event_id=$2 AND p.river_job_id=$3 AND p.inquiry_count=$6
		AND (SELECT count(*)=1 AND bool_and(event_id=$2 AND evidence_source=$4) FROM app.payment_facts WHERE payment_id=$1)
		AND (SELECT count(*)=$5 FROM app.river_job WHERE kind='publish_event' AND args->>'event_id'=$2::uuid::text)
		AND NOT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$1)
		FROM app.payments p WHERE payment_id=$1`, id, decision.EventID, jobID, winner, wantPublications, wantInquiryCount).Scan(&once))
	if !once {
		t.Fatal("winning decision, inquiry count, fact or publication did not survive the competing observation")
	}
}

func holdInFlightInquiry(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, id string, jobID int64, onSettled *payworker.SettlementRecorder, late payworker.ChargeResult) {
	t.Helper()
	ctx := t.Context()
	entered, release := make(chan struct{}), make(chan struct{})
	gateway := newStubGateway()
	gateway.statusFn = func(ctx context.Context, _ payworker.Inquiry) (payworker.ChargeResult, bool, error) {
		close(entered)
		select {
		case <-ctx.Done():
			return payworker.ChargeResult{}, false, ctx.Err()
		case <-release:
			return late, true, nil
		}
	}
	gateway.chargeFn = func(payworker.ChargeRequest) (payworker.ChargeResult, error) {
		return payworker.ChargeResult{}, errors.New("unexpected charge")
	}
	worker := payworker.Worker{Pool: pool, Gateway: gateway, Recorder: onSettled}
	job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID}, Args: payenqueue.Args{PaymentID: id}}
	done, runErr, _ := startBackground(t, ctx, func(ctx context.Context) error { return worker.Work(ctx, job) })
	select {
	case <-entered:
	case <-done:
		t.Fatalf("worker stopped before inquiry: %v", runErr())
	case <-time.After(5 * time.Second):
		t.Fatal("inquiry did not start")
	}
	for _, tc := range []struct {
		status payworker.ChargeStatus
		want   payworker.DecisionKind
		reason error
	}{
		{payworker.StatusInsufficient, payworker.DecisionInsufficient, payworker.ErrUnconfirmed},
		{payworker.StatusSucceeded, payworker.DecisionInsufficient, payworker.ErrInvalidReply},
		{payworker.StatusConflict, payworker.DecisionConflict, payworker.ErrInvalidReply},
		{payworker.StatusInsufficient, payworker.DecisionBlocked, payworker.ErrInvalidReply},
	} {
		var decision payworker.Decision
		result := payworker.ChargeResult{Status: tc.status, ProviderName: "stub"}
		check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			var err error
			decision, err = payworker.ApplyInquiryTx(ctx, tx, id, result, onSettled)
			return err
		}))
		if decision.Kind != tc.want || decision.EventID != "" {
			t.Fatalf("observation %s: got %+v, want %s", tc.status, decision, tc.want)
		}
		if err := decision.JobResult(); !errors.Is(err, tc.reason) {
			t.Fatalf("observation %s: job result = %v, want %v", tc.status, err, tc.reason)
		}
	}
	close(release)
	wantErr := payworker.ErrInvalidReply
	if err := runErr(); !errors.Is(err, wantErr) {
		t.Fatalf("late result = %v, want %v", err, wantErr)
	}
	check(t, worker.Work(ctx, job))
	var held bool
	check(t, db.QueryRow(ctx, `SELECT status='uncertain' AND dispatch_count=1 AND last_error_code='payment_review'
		AND river_job_id=$2 AND outcome_event_id IS NULL AND NOT EXISTS (SELECT FROM app.payment_facts WHERE payment_id=$1)
		FROM app.payments WHERE payment_id=$1`, id, jobID).Scan(&held))
	if charges, inquiries := gateway.counts(id); !held || charges != 0 || inquiries != 1 {
		t.Fatalf("dispute held=%t charges=%d inquiries=%d", held, charges, inquiries)
	}
}
