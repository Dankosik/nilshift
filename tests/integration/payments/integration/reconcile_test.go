//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/messaging/event"
	payenqueue "example.com/backend/internal/platform/payments/job"
	payments "example.com/backend/internal/platform/payments/schema"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/payments/events/outcome"
	"example.com/backend/tests/integration/payments/internal/app"
	"example.com/backend/tests/integration/payments/internal/svc"
	"example.com/backend/tests/integration/payments/maintenance"
)

func TestProcessingSnoozesUntilReview(t *testing.T) {
	ctx := t.Context()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := payments.EventsMigrations()
	newWorker := outcome.Settlement().Register
	const publications = 1
	opts.Config = c.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	pool := openWorkerPool(t, "payments", c.Config("payments_worker"))
	client, err := enqueue.NewInserter()
	check(t, err)
	id := uuid.NewV7().String()
	check(t, postgres.Transact(ctx, openPool(t, "payments", c.Config("payments_app")), func(tx pgx.Tx) error {
		_, err := payenqueue.StartTx(ctx, tx, client, payenqueue.Spec{
			PaymentID: id, TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
			ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(),
			AmountMinor: 100, Currency: "USD", PaymentToken: "tok_processing", PayBy: time.Now().Add(time.Hour),
		})
		return err
	}))
	var jobID int64
	check(t, db.QueryRow(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE kind='payment_settle_v1' RETURNING id").Scan(&jobID))
	proof := payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "ref_processing"}
	gw := newStubGateway()
	gw.chargeFn = func(payworker.ChargeRequest) (payworker.ChargeResult, error) { return proof, nil }
	gw.statusFn = func(_ context.Context, q payworker.Inquiry) (payworker.ChargeResult, bool, error) {
		if q.PaymentID != id || q.AmountMinor != 100 || q.Currency != "USD" {
			t.Errorf("poll or review lost the original terms: %+v", q)
		}
		status := proof
		status.PollAfter = 45 * time.Second
		return status, true, nil
	}
	registry, err := newWorker(ctx, pool, 1, gw)
	check(t, err)
	reader := oteltest.RecordMetrics(t)
	var logs probe.SyncBuffer
	previous := slog.Default()
	slog.SetDefault(correlation.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(previous) })
	probes := make(chan func(context.Context) bool, 1)
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return jobs.Runner{BeforeIntake: func(_ context.Context, ready func(context.Context) bool) error {
			probes <- ready
			return nil
		}}.Run(ctx, pool, registry)
	})
	await := func(query string, args ...any) {
		t.Helper()
		awaitSQLOrDone(t, ctx, db, done, runErr, 15*time.Second, 25*time.Millisecond, query, args...)
	}
	await(`SELECT EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='completed')`)
	var firstLeader string
	check(t, db.QueryRow(ctx, "SELECT leader_id FROM app.river_leader").Scan(&firstLeader))
	assertSnoozed := func(inquiry, pollSeconds int, expectedDeadline time.Time) time.Time {
		t.Helper()
		await(`SELECT state='scheduled' OR finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, jobID)
		var snoozed bool
		var deadline time.Time
		check(t, db.QueryRow(ctx, `SELECT p.poll_until, j.state='scheduled' AND j.attempt=0 AND coalesce(cardinality(j.errors),0)=0
			AND j.scheduled_at BETWEEN least(j.attempted_at + ($3::int-1)*interval '1 second', p.poll_until - interval '1 second')
				AND least(clock_timestamp() + ($3::int+1)*interval '1 second', p.poll_until + interval '1 second')
			AND p.poll_until IS NOT NULL AND p.poll_until < p.pay_by
			AND p.status='processing' AND p.payment_token IS NULL AND p.provider_charge_id='ref_processing' AND p.last_error_code IS NULL
			AND p.dispatch_count=1 AND p.inquiry_count=$2 AND p.outcome_event_id IS NULL
			FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE j.id=$1`, jobID, inquiry, pollSeconds).Scan(&deadline, &snoozed))
		if !expectedDeadline.IsZero() && !deadline.Equal(expectedDeadline) {
			t.Fatalf("polling deadline changed from %v to %v", expectedDeadline, deadline)
		}
		if !snoozed {
			t.Fatalf("processing after %d inquiries did not preserve the last attempt and schedule a bounded poll", inquiry)
		}
		return deadline
	}
	wake := func(secondsLeft int) time.Time {
		t.Helper()
		var deadline time.Time
		check(t, db.QueryRow(ctx, `WITH updated AS (
			UPDATE app.payments SET poll_until=clock_timestamp()+$2*interval '1 second'
			WHERE payment_id=$1 RETURNING river_job_id, poll_until
		) UPDATE app.river_job SET state='available', scheduled_at=now() FROM updated
			WHERE id=updated.river_job_id RETURNING updated.poll_until`, id, secondsLeft).Scan(&deadline))
		return deadline
	}
	initial := assertSnoozed(0, 30, time.Time{})
	var fullWindow bool
	check(t, db.QueryRow(ctx, `SELECT p.poll_until BETWEEN j.attempted_at + interval '15 minutes' AND clock_timestamp() + interval '15 minutes'
		FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, id).Scan(&fullWindow))
	if !fullWindow {
		t.Fatal("the first confirmed charge did not open a 15-minute polling window")
	}
	var ready func(context.Context) bool
	select {
	case ready = <-probes:
	default:
		t.Fatal("missing worker readiness signal")
	}
	for range 3 {
		if !ready(ctx) {
			t.Fatal("worker lost readiness while awaiting provider status")
		}
	}
	check(t, stop())
	var originalWindow, scheduled time.Time
	check(t, db.QueryRow(ctx, `SELECT p.poll_until, j.scheduled_at FROM app.payments p
		JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, id).Scan(&originalWindow, &scheduled))
	publish, err := outcome.NewSettlementRecorder()
	check(t, err)
	var observed payworker.Decision
	check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		var err error
		observed, err = payworker.ApplyInquiryTx(ctx, tx, id, proof, publish)
		return err
	}))
	var preserved bool
	check(t, db.QueryRow(ctx, `SELECT p.poll_until=$2 AND p.last_error_code IS NULL AND p.river_job_id=$3
		AND j.scheduled_at=$4 AND j.state='scheduled' AND j.attempt=0 FROM app.payments p
		JOIN app.river_job j ON j.id=$3 WHERE p.payment_id=$1`, id, originalWindow, jobID, scheduled).Scan(&preserved))
	if !preserved || observed.Kind != payworker.DecisionApplied || observed.EventID != "" || observed.JobResult() != nil {
		t.Fatalf("independent observation changed the polling job or window: preserved=%t decision=%+v", preserved, observed)
	}
	restarted, err := newWorker(ctx, pool, 1, gw)
	check(t, err)
	done, runErr, stop = startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, pool, restarted) })
	await(`SELECT count(*)=2 FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='completed'`)
	assertSnoozed(1, 30, initial)
	if charges, calls := gw.counts(id); charges != 1 || calls != 0 {
		t.Fatalf("probes or restart called Charge=%d Status=%d, want 1/0", charges, calls)
	}
	assertSnoozed(2, 45, wake(120))
	assertSnoozed(3, 45, wake(15))
	expired := wake(0)
	await(`SELECT state='completed' FROM app.river_job WHERE id=$1`, jobID)
	if charges, calls := gw.counts(id); charges != 1 || calls != 2 {
		t.Fatalf("before review: charges=%d inquiries=%d, want 1/2", charges, calls)
	}
	reconcile := func(paymentID string) {
		t.Helper()
		var reviewID int64
		check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			inserted, err := client.InsertTx(ctx, tx, payenqueue.ReconcileArgs{PaymentID: paymentID}, nil)
			if err == nil {
				reviewID = inserted.Job.ID
			}
			return err
		}))
		await(`SELECT state='completed' FROM app.river_job WHERE id=$1`, reviewID)
	}
	reconcile("")
	await(`SELECT status='processing' AND last_error_code='payment_review' AND inquiry_count=4
		AND poll_until=$2 AND dispatch_count=1 AND outcome_event_id IS NULL AND river_job_id=$3
		AND provider_name='stub' AND provider_charge_id='ref_processing'
		AND NOT EXISTS (SELECT FROM app.payment_facts) AND NOT EXISTS (SELECT FROM app.river_job WHERE kind='publish_event')
		FROM app.payments WHERE payment_id=$1`, id, expired, jobID)
	check(t, stop())
	diagnostics := pgtest.DiagnosticReader(t, db, "tests/diagnostics/sql/payments_saga.sql")
	var overdue bool
	check(t, diagnostics.QueryRow(ctx, `SELECT pay_by > now() AND poll_until=$2 AND overdue_for IS NOT NULL AND needs_review
		FROM diagnostics.payments_saga WHERE payment_id=$1`, id, expired).Scan(&overdue))
	if !overdue {
		t.Fatal("review must report overdue polling even before the dispatch deadline")
	}
	if charges, calls := gw.counts(id); charges != 1 || calls != 3 {
		t.Fatalf("after review: charges=%d inquiries=%d, want 1/3", charges, calls)
	}
	assertSettlementSignals(t, logs.String(), reader)
	operator := c.JobOperator(t, db)
	pruneReviewHistory(t, db, operator, 3)
	gw.statusFn = func(context.Context, payworker.Inquiry) (payworker.ChargeResult, bool, error) {
		confirmed := proof
		confirmed.Status = payworker.StatusSucceeded
		return confirmed, true, nil
	}
	done, runErr, stop = startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, pool, registry) })
	await(`SELECT EXISTS (SELECT FROM app.river_job j JOIN app.river_leader l ON j.attempted_by[1]=l.leader_id
		WHERE j.kind='payment_reconcile_v1' AND j.state='completed' AND l.leader_id <> $1)`, firstLeader)
	if charges, calls := gw.counts(id); charges != 1 || calls != 3 {
		t.Fatalf("new leader retried a payment under review: charges=%d inquiries=%d", charges, calls)
	}
	reconcile(id)
	check(t, stop())
	var settled bool
	check(t, db.QueryRow(ctx, `SELECT p.status='succeeded' AND p.dispatch_count=1 AND p.inquiry_count=5
		AND p.river_job_id=$2 AND p.last_error_code IS NULL AND p.provider_name='stub'
		AND p.provider_charge_id='ref_processing' AND f.provider_charge_id=p.provider_charge_id
		AND f.outcome=p.status AND f.event_id=p.outcome_event_id AND f.evidence_source='provider_inquiry'
		AND (SELECT count(*)=$3 AND count(*) FILTER (WHERE args->>'event_id'=p.outcome_event_id::text
			AND queue='publish' AND length(args->>'data')>0)=$3 FROM app.river_job WHERE kind='publish_event')
		FROM app.payments p JOIN app.payment_facts f USING (payment_id) WHERE p.payment_id=$1`,
		id, jobID, publications).Scan(&settled))
	if charges, calls := gw.counts(id); !settled || charges != 1 || calls != 4 {
		t.Fatalf("addressed inquiry: settled=%t charges=%d inquiries=%d", settled, charges, calls)
	}
	pruneReviewHistory(t, db, operator, 2)
}

func assertSettlementSignals(t *testing.T, logs string, reader *sdkmetric.ManualReader) {
	t.Helper()
	want := map[string]int64{"snoozed": 3, "success": 1}
	logged := make(map[string]int64)
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		var entry map[string]any
		check(t, json.Unmarshal([]byte(line), &entry))
		if entry["msg"] != "river attempt" || entry["kind"] != payenqueue.Kind {
			continue
		}
		outcome, _ := entry["outcome"].(string)
		if entry["level"] != "INFO" || entry["exhausted"] != false || (outcome == "snoozed" && entry["reason"] != "job_snoozed") {
			t.Errorf("unexpected settlement attempt: %s", line)
		}
		logged[outcome]++
	}
	counted := make(map[string]int64)
	for _, point := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "jobs_attempts_total") {
		kind, _ := point.Attributes.Value("job.kind")
		if kind.AsString() != payenqueue.Kind {
			continue
		}
		exhausted, _ := point.Attributes.Value("job.exhausted")
		if exhausted != attribute.BoolValue(false) {
			t.Error("settlement metric must report exhausted=false")
		}
		outcome, _ := point.Attributes.Value("job.outcome")
		counted[outcome.AsString()] += point.Value
	}
	if !maps.Equal(logged, want) || !maps.Equal(counted, want) {
		t.Errorf("settlement attempts in logs %v and metrics %v, want %v", logged, counted, want)
	}
}

func pruneReviewHistory(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, expected int) {
	t.Helper()
	ctx := t.Context()
	pruneCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cutoff := time.Now().Add(-time.Hour)
	_, err := db.Exec(ctx, "UPDATE app.river_job SET finalized_at = $1 WHERE state='completed'", cutoff.Add(-time.Hour))
	check(t, err)
	evidence := func() string {
		t.Helper()
		var snapshot string
		check(t, db.QueryRow(ctx, `SELECT jsonb_build_array(
			(SELECT to_jsonb(p) FROM app.payments p),
			(SELECT to_jsonb(f) FROM app.payment_facts f),
			(SELECT jsonb_agg(j ORDER BY j.id) FROM app.river_job j WHERE kind <> 'payment_reconcile_v1')
		)::text`).Scan(&snapshot))
		return snapshot
	}
	before := evidence()
	if _, err := maintenance.PruneReconciliationChecks(pruneCtx, pool, time.Time{}, 1); !errors.Is(err, jobs.ErrPruneConfig) {
		t.Fatalf("unapproved cutoff: %v", err)
	}
	canceled, stop := context.WithCancel(pruneCtx)
	stop()
	if _, err := maintenance.PruneReconciliationChecks(canceled, pool, cutoff, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled prune: %v", err)
	}
	preview, err := maintenance.PreviewReconciliationChecks(pruneCtx, pool, cutoff)
	check(t, err)
	if int(preview.EligibleCount) != expected {
		t.Fatalf("expected %d scans and inquiries: %+v", expected, preview)
	}
	assertRemaining := func(remaining int) {
		t.Helper()
		var count int
		check(t, db.QueryRow(ctx, "SELECT count(*) FROM app.river_job WHERE kind='payment_reconcile_v1'").Scan(&count))
		if count != remaining || evidence() != before {
			t.Fatalf("expected %d checks and unchanged payment, fact, settlement and publication, got %d checks", remaining, count)
		}
	}
	assertRemaining(expected)
	for remaining := expected; remaining >= 0; remaining-- {
		result, err := maintenance.PruneReconciliationChecks(pruneCtx, pool, cutoff, 1)
		check(t, err)
		deleted := min(remaining, 1)
		if result != deleted {
			t.Fatalf("expected %d deletions: %+v", deleted, result)
		}
		assertRemaining(remaining - deleted)
	}
}

func TestPaymentsReconciliation(t *testing.T) {
	ctx := t.Context()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := payments.EventsMigrations()
	opts.Config = c.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	workerConfig := c.Config("payments_worker")
	workerConfig.LockTimeoutMillis = 650
	workerConfig.StatementTimeoutMillis = 750
	pool := openWorkerPool(t, "payments", workerConfig)
	client, err := enqueue.NewInserter()
	check(t, err)

	locked, overdue, active := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	expiring, processing, deadline := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	malformed, late, finalized := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	lateProcessing := uuid.NewV7().String()
	for _, id := range []string{locked, overdue, active, expiring, processing, deadline, malformed, late, finalized, lateProcessing} {
		_, err = db.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
				payment_token, status, dispatch_count, uncertain_since, pay_by)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 100,
				'USD', 'tok_secret', 'uncertain', 1, now() - interval '1 hour',
				CASE WHEN $1 IN ($2::uuid, $3::uuid) THEN now() - interval '5 minutes' ELSE now() + interval '1 hour' END)`, id, locked, overdue)
		check(t, err)
	}
	_, err = db.Exec(ctx, `UPDATE app.payments SET status='pending', dispatch_count=0, uncertain_since=NULL
		WHERE payment_id IN ($1, $2, $3)`, deadline, late, finalized)
	check(t, err)
	paymentSvc, err := svc.New(openPool(t, "payments", c.Config("payments_app")))
	check(t, err)
	var owner svc.Actor
	check(t, db.QueryRow(ctx, "SELECT tenant_id::text, principal_id::text FROM app.payments WHERE payment_id=$1", overdue).Scan(&owner.TenantID, &owner.PrincipalID))
	reader := pgtest.DiagnosticReader(t, db, "tests/diagnostics/sql/payments_saga.sql")
	check(t, paymentSvc.CheckAccess(ctx))
	handler, err := app.Mount(service.LocalConfig{
		Profile: "local", ListenOn: freePort(t), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 16,
	}, paymentSvc, owner)
	check(t, err)
	api := httptest.NewServer(handler)
	defer api.Close()
	location := api.URL + "/v1/payments/" + overdue
	assertPayment(t, location, "processing", "1")
	lock, err := connectAdmin(t, ctx, c.AdminDSN("payments")).Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	_, err = lock.Exec(ctx, "SELECT FROM app.payments WHERE payment_id=$1 FOR UPDATE", locked)
	check(t, err)

	enqueueJob := func(args river.JobArgs) int64 {
		t.Helper()
		var id int64
		check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			inserted, err := client.InsertTx(ctx, tx, args, &river.InsertOpts{MaxAttempts: 1})
			if err == nil {
				id = inserted.Job.ID
			}
			return err
		}))
		return id
	}
	t.Run("unknown_status_cannot_authorize_charge", func(t *testing.T) {
		gateway := newStubGateway()
		gateway.statusFn = func(context.Context, payworker.Inquiry) (payworker.ChargeResult, bool, error) {
			return payworker.ChargeResult{
				Status: "unknown", ProviderName: "stub", ProviderChargeID: "ref_1",
			}, true, nil
		}
		gateway.chargeFn = func(payworker.ChargeRequest) (payworker.ChargeResult, error) {
			return payworker.ChargeResult{}, errors.New("unexpected charge")
		}
		worker := payworker.Worker{Pool: pool, Gateway: gateway, Recorder: &payworker.SettlementRecorder{}}
		job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: 1}, Args: payenqueue.Args{PaymentID: malformed}}
		err := worker.Work(t.Context(), job)
		if !errors.Is(err, payworker.ErrInvalidReply) {
			t.Errorf("malformed status inquiry returned %v, want %v", err, payworker.ErrInvalidReply)
		}
		if charges, statuses := gateway.counts(malformed); charges != 0 || statuses != 1 {
			t.Errorf("malformed status inquiry called Charge=%d Status=%d, want 0/1", charges, statuses)
		}
		var held bool
		check(t, db.QueryRow(t.Context(), `SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=1
			AND last_error_code IS NOT DISTINCT FROM 'payment_invalid_reply'
			FROM app.payments WHERE payment_id=$1`, malformed).Scan(&held))
		if !held {
			t.Error("malformed status inquiry did not retain the uncertain dispatch")
		}
	})
	t.Run("inquiry_and_settlement_roll_back_together", func(t *testing.T) {
		gateway := newStubGateway()
		failSink := errors.New("publication unavailable")
		recorder, err := payworker.EventsSettlement(payworker.Publication{
			Stream: "PAYMENTS", Encode: func(payworker.Outcome) (event.Message, error) { return event.Message{}, failSink },
		}).Recorder()
		check(t, err)
		worker := payworker.Worker{Pool: pool, Gateway: gateway, Recorder: recorder}
		job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: 1}, Args: payenqueue.Args{PaymentID: active}}
		for _, interrupted := range []bool{false, true} {
			work, cancel := context.WithCancel(t.Context())
			gateway.statusFn = func(context.Context, payworker.Inquiry) (payworker.ChargeResult, bool, error) {
				if interrupted {
					cancel()
				}
				return payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1"}, true, nil
			}
			err := worker.Work(work, job)
			cancel()
			if !errors.Is(err, failSink) {
				t.Fatalf("interrupted=%t: confirmed inquiry did not reach settlement: %v", interrupted, err)
			}
			var intact bool
			check(t, db.QueryRow(t.Context(), `SELECT status='uncertain' AND inquiry_count=0 AND river_job_id IS NULL
				FROM app.payments WHERE payment_id=$1`, active).Scan(&intact))
			if !intact {
				t.Fatal("rolled back settlement left a partial inquiry update")
			}
		}
	})

	stale, release := make(chan struct{}), make(chan struct{})
	charging, respond := make(chan struct{}, 1), make(chan struct{})
	inFlight, finish := make(chan struct{}, 3), make(chan struct{})
	clock := connectAdmin(t, ctx, c.AdminDSN("payments"))
	gw := newStubGateway()
	gw.chargeFn = func(req payworker.ChargeRequest) (payworker.ChargeResult, error) {
		if req.PaymentID == late || req.PaymentID == finalized {
			charging <- struct{}{}
			select {
			case <-respond:
				return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "late"}, nil
			case <-ctx.Done():
				return payworker.ChargeResult{}, ctx.Err()
			}
		}
		t.Error("attempted a second charge")
		return payworker.ChargeResult{}, errors.New("unexpected charge")
	}
	gw.statusFn = func(call context.Context, q payworker.Inquiry) (payworker.ChargeResult, bool, error) {
		id := q.PaymentID
		_, calls := gw.counts(id)
		if id == late {
			return payworker.ChargeResult{}, false, nil
		}
		if id == locked {
			inFlight <- struct{}{}
			select {
			case <-finish:
			case <-call.Done():
				return payworker.ChargeResult{}, false, call.Err()
			}
		}
		if id == processing {
			switch calls {
			case 1:
				return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "ref_processing"}, true, nil
			case 2:
				return payworker.ChargeResult{Status: payworker.StatusInsufficient}, true, nil
			case 3:
				return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "different"}, true, nil
			}
			return payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_processing"}, true, nil
		}
		if id == lateProcessing {
			if calls > 1 {
				return payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "late_processing"}, true, nil
			}
			_, err := clock.Exec(ctx, "UPDATE app.payments SET pay_by=clock_timestamp() WHERE payment_id=$1", id)
			return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "late_processing"}, true, err
		}
		if id == expiring {
			_, err := clock.Exec(ctx, "UPDATE app.payments SET pay_by=clock_timestamp() WHERE payment_id=$1", id)
			return payworker.ChargeResult{}, false, err
		}
		if id == active && calls == 1 {
			close(stale)
			select {
			case <-release:
			case <-call.Done():
				return payworker.ChargeResult{}, false, call.Err()
			}
			return payworker.ChargeResult{Status: payworker.StatusDeclined, ProviderName: "stub", ProviderChargeID: "ref_" + id, DeclineCode: "private_provider_canary"}, true, nil
		}
		res := payworker.ChargeResult{
			ProviderName: "stub", ProviderChargeID: "ref_" + id,
			Status: payworker.StatusDeclined, DeclineCode: "private_provider_canary",
		}
		if id == overdue {
			switch calls {
			case 1:
				return res, true, errors.New("secret outage details")
			case 2:
				return res, false, nil
			case 3:
				res.Status = payworker.StatusProcessing
				res.DeclineCode = ""
			case 4:
				res.ProviderChargeID = ""
			case 5:
				<-call.Done()
				if !errors.Is(call.Err(), context.DeadlineExceeded) {
					t.Errorf("status inquiry ended without a timeout: %v", call.Err())
				}
				return res, true, call.Err()
			case 6:
				return payworker.ChargeResult{Status: payworker.StatusInsufficient}, true, nil
			}
		}
		return res, true, nil
	}
	registry, err := outcome.Settlement().Register(ctx, pool, 3, gw)
	check(t, err)
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return jobs.Run(ctx, pool, registry)
	})
	await := func(query string, args ...any) {
		t.Helper()
		awaitSQLOrDone(t, ctx, db, done, runErr, 10*time.Second, 25*time.Millisecond, query, args...)
	}
	await(`SELECT EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='cancelled')`)
	assertReview := func(count int) {
		t.Helper()
		if charges, statuses := gw.counts(overdue); charges != 0 || statuses != count {
			t.Fatalf("review called Charge=%d Status=%d, want 0/%d", charges, statuses, count)
		}
		status := "uncertain"
		if count >= 3 {
			status = "processing"
		}
		var held bool
		check(t, reader.QueryRow(ctx, `SELECT needs_review AND status=$3 AND inquiry_count=$2 AND poll_until IS NULL
			AND overdue_for >= interval '5 minutes' AND fact_event_id IS NULL AND outbox_job_id IS NULL
			AND strpos(to_jsonb(p)::text, 'secret') = 0 FROM diagnostics.payments_saga p WHERE payment_id=$1`,
			overdue, count, status).Scan(&held))
		if !held {
			t.Fatalf("missing redacted review after inquiry %d", count)
		}
	}
	assertReview(1)
	assertPayment(t, location, "under_review", "")
	waitJob := func(id int64, state string) {
		t.Helper()
		await(`SELECT state::text=$2 FROM app.river_job WHERE id=$1`, id, state)
	}
	waitJob(enqueueJob(payenqueue.ReconcileArgs{}), "completed")
	assertReview(1)
	check(t, lock.Rollback(ctx))
	for _, tc := range []struct {
		id, reviewState, status, reference string
	}{
		{late, "cancelled", "processing", "late"},
		{finalized, "completed", "declined", "ref_" + finalized},
	} {
		original := enqueueJob(payenqueue.Args{PaymentID: tc.id})
		select {
		case <-charging:
		case <-time.After(5 * time.Second):
			t.Fatal("charge did not start")
		}
		waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: tc.id}), tc.reviewState)
		respond <- struct{}{}
		await(`SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, original)
		var intact bool
		check(t, db.QueryRow(ctx, `SELECT river_job_id=$2 AND dispatch_count=1 AND inquiry_count=1 AND provider_name='stub'
			AND status=$3 AND provider_charge_id=$4 AND (last_error_code IS NOT DISTINCT FROM 'payment_review')=$5
			AND poll_until IS NULL AND (outcome_event_id IS NULL)=$5 FROM app.payments WHERE payment_id=$1`,
			tc.id, original, tc.status, tc.reference, tc.id == late).Scan(&intact))
		if !intact {
			t.Errorf("late charge reply lost review evidence or overwrote settlement after %s review", tc.reviewState)
		}
		if tc.id == late {
			waitJob(original, "completed")
			continue
		}
		check(t, db.QueryRow(ctx, `SELECT EXISTS(
			SELECT FROM app.payment_disputes d JOIN app.payment_facts f USING(payment_id)
			JOIN app.payment_publications b ON b.event_id=f.event_id
			WHERE d.payment_id=$1 AND d.outcome_event_id=f.event_id
			AND d.observed_status='processing' AND d.provider_name='stub'
			AND d.provider_charge_id='late' AND d.evidence_source='provider_direct'
			AND f.outcome='declined' AND f.provider_charge_id=$2
			AND (SELECT count(*)=1 AND bool_and(id=b.job_id) FROM app.river_job
				WHERE queue='publish' AND args->>'event_id'=f.event_id::text)
			AND (SELECT state='cancelled' FROM app.river_job WHERE id=$3))`, tc.id, tc.reference, original).Scan(&intact))
		if !intact {
			t.Error("late processing on another charge must open a dispute and preserve the original obligation")
		}
	}
	waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: overdue}), "cancelled")
	assertReview(2)
	processingInquiry := enqueueJob(payenqueue.ReconcileArgs{PaymentID: overdue})
	await(`SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, processingInquiry)
	var completed bool
	check(t, db.QueryRow(ctx, `SELECT state='completed' AND attempt=1 AND coalesce(cardinality(errors),0)=0
		FROM app.river_job WHERE id=$1`, processingInquiry).Scan(&completed))
	if !completed {
		t.Fatal("confirmed processing status did not complete the inquiry cleanly")
	}
	assertReview(3)
	assertPayment(t, location, "under_review", "")
	for count := 4; count <= 6; count++ {
		waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: overdue}), "cancelled")
		assertReview(count)
	}
	_, err = db.Exec(ctx, `ALTER TABLE app.river_job ADD CONSTRAINT refuse_publication
		CHECK (kind <> 'publish_event') NOT VALID`)
	check(t, err)
	waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: overdue}), "discarded")
	assertReview(7)
	_, err = db.Exec(ctx, "ALTER TABLE app.river_job DROP CONSTRAINT refuse_publication")
	check(t, err)
	waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: overdue}), "completed")
	assertPayment(t, location, "declined", "")
	waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: overdue}), "completed")
	if charges, statuses := gw.counts(overdue); charges != 0 || statuses != 8 {
		t.Fatalf("review and replay called Charge=%d Status=%d, want 0/8", charges, statuses)
	}

	var contenders []int64
	for _, args := range []river.JobArgs{
		payenqueue.Args{PaymentID: locked}, payenqueue.ReconcileArgs{}, payenqueue.ReconcileArgs{PaymentID: locked},
	} {
		contenders = append(contenders, enqueueJob(args))
		select {
		case <-inFlight:
		case <-time.After(5 * time.Second):
			t.Fatalf("missing concurrent inquiry for %s", args.Kind())
		}
	}
	close(finish)
	for _, job := range contenders {
		waitJob(job, "completed")
	}
	if charges, statuses := gw.counts(locked); charges != 0 || statuses != 3 {
		t.Fatalf("settlement race called Charge=%d Status=%d, want 0/3", charges, statuses)
	}

	retry := enqueueJob(payenqueue.Args{PaymentID: active})
	select {
	case <-stale:
	case <-time.After(10 * time.Second):
		t.Fatal("ordinary retry did not inquire")
	}
	waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: active}), "completed")
	close(release)
	waitJob(retry, "completed")
	poll := enqueueJob(payenqueue.Args{PaymentID: processing})
	waitJob(poll, "scheduled")
	_, err = db.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE id=$1", poll)
	check(t, err)
	waitJob(poll, "discarded")
	waitJob(enqueueJob(payenqueue.Args{PaymentID: processing}), "cancelled")
	waitJob(enqueueJob(payenqueue.ReconcileArgs{PaymentID: processing}), "completed")
	var disputed bool
	check(t, reader.QueryRow(ctx, `SELECT status='processing' AND dispatch_count=1 AND inquiry_count=3
		AND needs_review AND dispute_opened_at IS NOT NULL AND fact_event_id IS NULL AND outbox_job_id IS NULL
		FROM diagnostics.payments_saga WHERE payment_id=$1`, processing).Scan(&disputed))
	if charges, statuses := gw.counts(processing); !disputed || charges != 0 || statuses != 3 {
		t.Fatalf("disputed charge reopened by review: disputed=%t charges=%d statuses=%d", disputed, charges, statuses)
	}
	check(t, db.QueryRow(ctx, `SELECT p.provider_name='stub' AND p.provider_charge_id='ref_processing'
		AND d.provider_name='stub' AND d.provider_charge_id='different' AND d.observed_status='processing'
		FROM app.payments p JOIN app.payment_disputes d USING (payment_id) WHERE payment_id=$1`, processing).Scan(&disputed))
	if !disputed {
		t.Fatal("review lost original or conflicting charge proof")
	}
	blocker, err := clock.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, blocker) }()
	_, err = blocker.Exec(ctx, "SELECT FROM app.payments WHERE payment_id=$1 FOR UPDATE", deadline)
	check(t, err)
	retry = enqueueJob(payenqueue.Args{PaymentID: deadline})
	await(`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)))`, clock.PgConn().PID())
	_, err = blocker.Exec(ctx, "UPDATE app.payments SET pay_by=clock_timestamp() WHERE payment_id=$1", deadline)
	check(t, err)
	check(t, blocker.Commit(ctx))
	waitJob(retry, "completed")
	latePoll := enqueueJob(payenqueue.Args{PaymentID: lateProcessing})
	waitJob(latePoll, "scheduled")
	var saved bool
	check(t, reader.QueryRow(ctx, `SELECT status='processing' AND pay_by <= now() AND overdue_for IS NULL
		AND poll_until BETWEEN pay_by + interval '15 minutes' AND now() + interval '15 minutes'
		AND dispatch_count=1 AND inquiry_count=1 AND payment_job_id=$2 AND outcome_event_id IS NULL
		FROM diagnostics.payments_saga WHERE payment_id=$1`, lateProcessing, latePoll).Scan(&saved))
	if !saved {
		t.Fatal("late processing proof must open its own window after the dispatch deadline")
	}
	_, err = db.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", latePoll)
	check(t, err)
	waitJob(enqueueJob(payenqueue.ReconcileArgs{}), "completed")
	if charges, inquiries := gw.counts(lateProcessing); charges != 0 || inquiries != 1 {
		t.Fatalf("scan took over before polling expired: charges=%d inquiries=%d", charges, inquiries)
	}
	waitJob(enqueueJob(payenqueue.Args{PaymentID: lateProcessing}), "completed")
	check(t, reader.QueryRow(ctx, `SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2
		AND NOT needs_review AND fact_event_id=outcome_event_id AND outbox_job_id IS NOT NULL
		FROM diagnostics.payments_saga WHERE payment_id=$1`, lateProcessing).Scan(&saved))
	if !saved {
		t.Fatal("settlement did not resume polling after dispatch expired")
	}
	waitJob(enqueueJob(payenqueue.Args{PaymentID: expiring}), "discarded")
	check(t, stop())
	var declined bool
	check(t, db.QueryRow(ctx, `SELECT p.status='declined' AND p.decline_code='expired_before_dispatch'
		AND p.dispatch_count=0 AND p.inquiry_count=0 AND f.evidence_source='pre_send_rejected'
		FROM app.payments p JOIN app.payment_facts f ON f.event_id=p.outcome_event_id
		WHERE p.payment_id=$1`, deadline).Scan(&declined))
	if !declined {
		t.Fatal("dispatch did not recheck the deadline after acquiring the row lock")
	}
	var expired bool
	check(t, reader.QueryRow(ctx, `SELECT status='uncertain' AND overdue_for IS NOT NULL
		AND dispatch_count=1 AND inquiry_count=1 AND fact_event_id IS NULL AND outbox_job_id IS NULL
		FROM diagnostics.payments_saga p
		WHERE p.payment_id=$1`, expiring).Scan(&expired))
	if !expired {
		t.Fatal("an empty lookup at expiry cannot release an already dispatched payment")
	}
	for id, reviews := range map[string]int{overdue: 8, active: 1, locked: 2} {
		var settled bool
		check(t, db.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(status='declined'
			AND fact_outcome='declined' AND fact_evidence_source='provider_inquiry'
			AND fact_event_id=outcome_event_id AND outbox_job_id IS NOT NULL AND dispatch_count=1
			AND inquiry_count=$2::int + (SELECT count(river_job_id) FROM app.payments WHERE payment_id=$1)
			AND NOT needs_review AND overdue_for IS NULL)
			FROM diagnostics.payments_saga WHERE payment_id=$1`, id, reviews).Scan(&settled))
		if !settled {
			t.Fatalf("expected one confirmed decline and publication for %s", id)
		}
	}
	t.Run("pending_without_job_diagnostics", func(t *testing.T) {
		id := uuid.NewV7().String()
		_, err := db.Exec(ctx, `INSERT INTO app.payments
			(payment_id,tenant_id,principal_id,reservation_id,order_id,amount_minor,currency,payment_token,pay_by,created_at)
			VALUES ($1,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1200,'USD','tok_pending',now(),now()-interval '5 minutes')`, id)
		check(t, err)
		assertMissing := func(missing bool) {
			t.Helper()
			var matches bool
			check(t, reader.QueryRow(ctx, `SELECT pending_without_job=$2 AND (pending_without_job_for IS NOT NULL)=$2
				AND (pending_without_job_for IS NULL OR pending_without_job_for>=interval '5 minutes') AND overdue_for IS NULL
				FROM diagnostics.payments_saga WHERE payment_id=$1`, id, missing).Scan(&matches))
			if !matches {
				t.Fatalf("expected pending_without_job=%t", missing)
			}
		}
		assertMissing(true)
		_, err = db.Exec(ctx, `INSERT INTO app.river_job(kind,queue,args,state,max_attempts,finalized_at)
			SELECT 'payment_settle_v1','payments',jsonb_build_object('payment_id',$1::uuid),state,1,
			CASE WHEN state='cancelled' THEN now() END FROM unnest(ARRAY['available','cancelled']::app.river_job_state[]) AS state`, id)
		check(t, err)
		assertMissing(false)
		_, err = db.Exec(ctx, `UPDATE app.river_job SET state='pending' WHERE args->>'payment_id'=$1 AND state='available'`, id)
		check(t, err)
		assertMissing(true)
		_, err = db.Exec(ctx, `UPDATE app.river_job SET state='scheduled' WHERE args->>'payment_id'=$1 AND state='pending'`, id)
		check(t, err)
		assertMissing(false)
		_, err = db.Exec(ctx, `UPDATE app.river_job SET state='discarded',finalized_at=now() WHERE args->>'payment_id'=$1 AND state='scheduled'`, id)
		check(t, err)
		assertMissing(true)
	})
}
