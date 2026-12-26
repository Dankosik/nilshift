//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
)

type mailBacklogRow struct {
	DeliveryID    string
	SourceKind    string
	Status        string
	AttemptCount  int64
	LastErrorCode *string
	JobState      *string
	MatchedJobID  *int64
}

type jobAttemptKey struct {
	queue     string
	kind      string
	outcome   string
	exhausted string
}

func queryMailBacklogRO(t *testing.T, ctx context.Context, roConn *pgx.Conn, mandatoryKinds string) []mailBacklogRow {
	t.Helper()
	var out []mailBacklogRow
	check(t, pgx.BeginTxFunc(ctx, roConn, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if mandatoryKinds != "" {
			if _, err := tx.Exec(ctx, "SELECT set_config('app.mandatory_mail_source_kinds', $1, true)", mandatoryKinds); err != nil {
				return err
			}
		}
		rows, err := tx.Query(ctx, `SELECT delivery_id, source_kind, status, attempt_count,
			last_error_code, job_state, matched_job_id FROM diagnostics.mail_backlog`)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[mailBacklogRow])
		return err
	}))
	return out
}

func collectJobAttempts(t *testing.T, reader *sdkmetric.ManualReader) map[jobAttemptKey]int64 {
	t.Helper()
	counts := map[jobAttemptKey]int64{}
	metrics := oteltest.CollectMetrics(t, reader)
	if _, ok := metrics["jobs_attempts_total"]; !ok {
		return counts
	}
	for _, dp := range oteltest.IntSumPoints(t, metrics, "jobs_attempts_total") {
		queue, _ := dp.Attributes.Value("job.queue")
		kind, _ := dp.Attributes.Value("job.kind")
		outcome, _ := dp.Attributes.Value("job.outcome")
		var exhausted string
		if v, ok := dp.Attributes.Value("job.exhausted"); ok {
			exhausted = v.String()
		}
		counts[jobAttemptKey{
			queue:     queue.AsString(),
			kind:      kind.AsString(),
			outcome:   outcome.AsString(),
			exhausted: exhausted,
		}] += dp.Value
	}
	return counts
}

func checkMailAttemptMetrics(t *testing.T, reader *sdkmetric.ManualReader, final string) {
	t.Helper()
	metrics := oteltest.CollectMetrics(t, reader)
	counts := oteltest.IntSumPoints(t, metrics, "jobs_attempts_total")
	durations := oteltest.HistogramPoints(t, metrics, "jobs_attempt_duration_seconds")
	if len(counts) != 2 || len(durations) != 2 {
		t.Fatal("expected one counter and one duration series per job outcome")
	}
	for _, outcome := range []string{"failed", final} {
		labels := []attribute.KeyValue{
			attribute.String("job.queue", "mail"),
			attribute.String("job.kind", "mail_send_v1"),
			attribute.String("job.outcome", outcome),
		}
		wantDuration := attribute.NewSet(labels...)
		wantCount := attribute.NewSet(append(labels, attribute.Bool("job.exhausted", false))...)
		var counted, timed bool
		for _, dp := range counts {
			counted = counted || dp.Attributes.Equals(&wantCount) && dp.Value == 1
		}
		for _, dp := range durations {
			timed = timed || dp.Attributes.Equals(&wantDuration) && dp.Count == 1 && dp.Sum > 0
		}
		if !counted || !timed {
			t.Fatalf("expected one %s mail attempt with bounded job labels", outcome)
		}
	}
}

func TestInvitationMailDiagnosticSignalsAndRecovery(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	reader := oteltest.RecordMetrics(t)
	admin := connectConn(t, cluster.AdminDSN("invitations"))

	roConn := pgtest.DiagnosticReader(t, admin, "mail_backlog.sql", "river_backlog.sql", "request_receipt_by_op_ref.sql")
	for _, stmt := range []string{
		"SELECT email FROM app.invitations",
		"SELECT provider_message_id FROM app.mail_deliveries",
		"SELECT principal_id FROM app.request_receipt",
		"SELECT idempotency_key FROM app.request_receipt",
		"SELECT response FROM app.request_receipt",
		"SELECT args FROM app.river_job",
		"SELECT errors FROM app.river_job",
		"SELECT metadata FROM app.river_job",
		"UPDATE app.mail_deliveries SET status = 'cancelled'",
	} {
		_, err := roConn.Exec(ctx, stmt)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("diagnostic access to %q = %v, want 42501", stmt, err)
		}
	}

	appPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	workerPool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))

	enqueueMail := openProducer(t, appPool, producer.Attach)
	mailSrv := startResendStub(t)
	workerClient := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))

	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}

	createInvitation := func(tb *testing.T, recipient string) (string, string) {
		tb.Helper()
		invID := uuid.New().String()
		return invID, createInvitationWithMail(tb, ctx, appPool, admin, enqueueMail, invID, recipient)
	}

	var snapshot map[string]metricdata.Metrics
	runWorkerUntil := func(tb *testing.T, cond string, args ...any) {
		tb.Helper()
		done, errFn, stopRun := startBackground(tb, ctx, func(runCtx context.Context) error {
			return mailWorker.Run(runCtx, workerPool, workerClient, 2, 2*time.Second)
		})
		awaitSQLOrDone(tb, ctx, admin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
		snapshot = oteltest.CollectMetrics(tb, reader)
		check(tb, stopRun())
	}

	t.Run("normal_completed_delivery_has_zero_backlog_and_op_ref_receipt", func(t *testing.T) {
		scope := idempotency.Scope{
			TenantID:    uuid.New().String(),
			PrincipalID: uuid.New().String(),
			Operation:   "invitations.create",
			Key:         uuid.New().String(),
		}
		_, err := admin.Exec(ctx, `INSERT INTO app.request_receipt
			(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
			VALUES ($1, $2, $3, $4, 1, '{}'::jsonb, 1, 201, '{}'::jsonb)`,
			scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key)
		check(t, err)

		_, delID := createInvitation(t, "normal-signal@example.test")
		expect(t, roConn, `SELECT status='pending' AND river_job_id IS NULL AND matched_job_id IS NOT NULL
			AND job_state='available' FROM diagnostics.mail_backlog WHERE delivery_id=$1`, delID)
		pgtest.AwaitSQL(t, roConn, time.Second, 10*time.Millisecond, `SELECT oldest_due IS NOT NULL AND job_count=1 FROM diagnostics.river_backlog
			WHERE queue='mail' AND job_state='available'`)
		runWorkerUntil(t, "SELECT status = 'sent' FROM app.mail_deliveries WHERE delivery_id = $1", delID)

		if rows := queryMailBacklogRO(t, ctx, roConn, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows for completed delivery, got %+v", rows)
		}

		expect(t, roConn, "SELECT NOT EXISTS (SELECT FROM diagnostics.request_receipt_by_op_ref)")
		tx, err := roConn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		check(t, err)
		defer func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_ = postgres.Rollback(cleanCtx, tx)
		}()
		_, err = tx.Exec(ctx, "SELECT set_config('app.op_ref', $1, true)", scope.Ref())
		check(t, err)
		var operation string
		var compVer, respVer, httpStatus int64
		var acceptedAt time.Time
		check(t, tx.QueryRow(ctx, "SELECT * FROM diagnostics.request_receipt_by_op_ref").Scan(&operation, &compVer, &respVer, &httpStatus, &acceptedAt))
		check(t, tx.Commit(ctx))
		if operation != "invitations.create" || httpStatus != 201 {
			t.Fatalf("unexpected op_ref receipt lookup: op=%q status=%d", operation, httpStatus)
		}

		var leaderPresent bool
		var leaderExpires *time.Time
		check(t, roConn.QueryRow(ctx, "SELECT * FROM diagnostics.river_leader").Scan(&leaderPresent, &leaderExpires))
		if leaderPresent || leaderExpires != nil {
			t.Fatalf("expected no active river leader after clean stop, got present=%t expires=%v", leaderPresent, leaderExpires)
		}
		expect(t, roConn, `SELECT NOT EXISTS (SELECT FROM diagnostics.river_backlog)
			AND NOT EXISTS (SELECT FROM diagnostics.river_jobs)`)
		counts := collectJobAttempts(t, reader)
		wantKey := jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "success", exhausted: "false"}
		if counts[wantKey] < 1 {
			t.Fatalf("expected successful mail job attempt metric, got %v", counts)
		}
	})

	t.Run("expired_mandatory_notice_caught_by_sql", func(t *testing.T) {
		_, delID := createInvitation(t, "expired-mandatory@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by = now() - interval '1 minute' WHERE delivery_id = $1", delID)
		check(t, err)

		callsBefore := mailSrv.callsTotal()
		runWorkerUntil(t, "SELECT status = 'cancelled' AND last_error_code = 'expired' FROM app.mail_deliveries WHERE delivery_id = $1", delID)
		if mailSrv.callsTotal() != callsBefore {
			t.Fatalf("expired delivery should make 0 provider POSTs, got %d", mailSrv.callsTotal()-callsBefore)
		}

		if rows := queryMailBacklogRO(t, ctx, roConn, ""); len(rows) != 0 {
			t.Fatalf("expected optional backlog query to ignore expired notice without mandatory filter, got %+v", rows)
		}
		backlog := queryMailBacklogRO(t, ctx, roConn, "invitation")
		if len(backlog) != 1 || backlog[0].DeliveryID != delID || backlog[0].Status != "cancelled" ||
			backlog[0].LastErrorCode == nil || *backlog[0].LastErrorCode != "expired" ||
			backlog[0].JobState == nil || *backlog[0].JobState != "completed" {
			t.Fatalf("expected mandatory expired notice in backlog SQL, got %+v", backlog)
		}
		_, err = admin.Exec(ctx, "DELETE FROM app.mail_deliveries WHERE delivery_id = $1", delID)
		check(t, err)
	})

	t.Run("temporary_limit_preserves_last_attempt", func(t *testing.T) {
		_, id := createInvitation(t, "throttled@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", id)
		check(t, err)
		mailSrv.queue(id, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "7200"})
		runWorkerUntil(t, `SELECT state='scheduled' OR finalized_at IS NOT NULL
			FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
		counts := collectJobAttempts(t, reader)
		if counts[jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "snoozed", exhausted: "false"}] != 1 ||
			counts[jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "failed", exhausted: "true"}] != 0 {
			t.Fatalf("unexpected throttle signals: %v", counts)
		}
		expect(t, admin, `SELECT d.status='pending' AND d.attempt_count=1 AND d.last_error_code IS NULL
			AND j.state='scheduled' AND j.attempt=0 AND coalesce(cardinality(j.errors),0)=0
			AND j.scheduled_at >= j.attempted_at + interval '2 hours'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", id)
		check(t, err)
		runWorkerUntil(t, `SELECT d.status='sent' AND d.attempt_count=2 AND j.state='completed' AND j.attempt=1
			FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
		if mailSrv.callsFor(id) != 2 {
			t.Fatal("expected a retry with the same delivery key")
		}
	})

	t.Run("quotas_preserve_the_last_attempt_and_remain_visible", func(t *testing.T) {
		logs := captureLogs(t)
		spans := oteltest.RecordSpans(t)
		gauge := func(name, kind string) int64 {
			t.Helper()
			g, ok := snapshot[name].Data.(metricdata.Gauge[int64])
			if ok {
				for _, p := range g.DataPoints {
					if k, _ := p.Attributes.Value("limit_kind"); k.AsString() == kind {
						return p.Value
					}
				}
			}
			t.Fatalf("missing %s for %s", name, kind)
			return 0
		}
		resume := func(id string, attempts int64, want bool) {
			t.Helper()
			check(t, postgres.Transact(ctx, workerPool, func(tx pgx.Tx) error {
				resumed, err := mailworker.ResumeQuotaTx(ctx, tx, id, attempts)
				if err == nil && resumed != want {
					t.Errorf("resumed=%v, want %v on recorded attempt %d", resumed, want, attempts)
				}
				return err
			}))
		}
		snoozed := jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "snoozed", exhausted: "false"}
		before := collectJobAttempts(t, reader)[snoozed]
		block := func(name, delay, code string) string {
			t.Helper()
			_, id := createInvitation(t, "quota@example.test")
			if delay == "172800" {
				_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=now()+interval '1 hour' WHERE delivery_id=$1", id)
				check(t, err)
			}
			_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", id)
			check(t, err)
			mailSrv.queue(id, stubMailAction{status: 429, errorName: name, retryAfter: delay})
			runWorkerUntil(t, `SELECT state='scheduled' OR finalized_at IS NOT NULL
				FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
			expect(t, roConn, `SELECT status='pending' AND last_error_code=$2 AND attempt_count=1
				AND job_state='scheduled' AND job_attempt=0 AND max_attempts=1
				FROM diagnostics.mail_backlog WHERE delivery_id=$1`, id, code)
			expect(t, admin, `SELECT coalesce(cardinality(j.errors),0)=0 AND j.scheduled_at<=d.send_by + interval '2 seconds'
				FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
			return id
		}
		daily := block("daily_quota_exceeded", "", "mail_daily_quota_exceeded")
		monthly := block("monthly_quota_exceeded", "invalid", "mail_monthly_quota_exceeded")
		held := block("daily_quota_exceeded", "172800", "mail_daily_quota_exceeded")
		expect(t, admin, `SELECT scheduled_at BETWEEN least(send_by, reset_at)
			AND least(send_by, reset_at + interval '30 seconds') + interval '2 seconds'
			FROM (SELECT j.scheduled_at, d.send_by,
				(date_trunc('day', j.attempted_at AT TIME ZONE 'UTC') + interval '1 day') AT TIME ZONE 'UTC' AS reset_at
				FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1) AS timing`, daily)
		expect(t, admin, `SELECT j.scheduled_at >= least(d.send_by,
			(date_trunc('month', j.attempted_at AT TIME ZONE 'UTC') + interval '1 month') AT TIME ZONE 'UTC')
			FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, monthly)
		expect(t, admin, `SELECT j.scheduled_at>=d.send_by
			FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, held)
		counts := collectJobAttempts(t, reader)
		if counts[snoozed]-before != 3 || counts[jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "failed", exhausted: "true"}] != 0 {
			t.Fatalf("unexpected quota signals: %v", counts)
		}
		var attempts int
		for _, span := range spans.Ended() {
			if span.Name() == "river.attempt" {
				attempts++
				if span.Status().Code != codes.Unset {
					t.Fatalf("unexpected quota span status %v", span.Status())
				}
			}
		}
		out := logs.String()
		if attempts != 3 || strings.Count(out, `"outcome":"snoozed"`) != 3 || strings.Contains(out, `"level":"ERROR"`) ||
			!strings.Contains(out, `"limit_kind":"daily_quota"`) || !strings.Contains(out, `"limit_kind":"monthly_quota"`) {
			t.Fatalf("unexpected quota diagnostics with %d attempts", attempts)
		}
		var earliest time.Time
		check(t, admin.QueryRow(ctx, "SELECT send_by FROM app.mail_deliveries WHERE delivery_id=$1", held).Scan(&earliest))
		if gauge("mail_quota_blocked_deliveries", "daily_quota") != 2 || gauge("mail_quota_blocked_deliveries", "monthly_quota") != 1 ||
			gauge("mail_quota_at_risk_deliveries", "daily_quota") < 1 || gauge("mail_quota_earliest_send_by_timestamp_seconds", "daily_quota") != earliest.Unix() {
			t.Fatal("quota backlog did not survive a worker restart")
		}
		resume(held, 1, false)
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", held)
		check(t, err)
		runWorkerUntil(t, `SELECT state='scheduled' OR finalized_at IS NOT NULL FROM app.river_job WHERE args->>'delivery_id'=$1`, held)
		if mailSrv.callsFor(held) != 1 {
			t.Fatal("an early claim bypassed a persisted quota wait")
		}
		expect(t, roConn, `SELECT status='pending' AND attempt_count=1 AND job_attempt=0 AND job_state='scheduled'
			FROM diagnostics.mail_backlog WHERE delivery_id=$1`, held)
		resume(daily, 1, true)
		resume(daily, 1, false)
		mailSrv.queue(daily, stubMailAction{status: 429, errorName: "daily_quota_exceeded"})
		runWorkerUntil(t, `SELECT job_state='scheduled' AND attempt_count=2 AND job_attempt=0
			FROM diagnostics.mail_backlog WHERE delivery_id=$1`, daily)
		resume(daily, 1, false)
		resume(daily, 2, true)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET scheduled_at=now()+interval '10 minutes' WHERE args->>'delivery_id'=$1", held)
		check(t, err)
		runWorkerUntil(t, `SELECT d.status='sent' AND d.attempt_count=3 AND d.last_error_code IS NULL
			AND j.state='completed' AND j.attempt=1 FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, daily)
		if gauge("mail_quota_at_risk_deliveries", "daily_quota") != 1 {
			t.Fatal("an earlier River schedule hid the provider hold through expiry")
		}
		resume(daily, 3, false)
		_, err = admin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=(SELECT source_id FROM app.mail_deliveries WHERE delivery_id=$1)", monthly)
		check(t, err)
		resume(monthly, 1, true)
		runWorkerUntil(t, "SELECT status='cancelled' AND last_error_code='revoked' FROM app.mail_deliveries WHERE delivery_id=$1", monthly)
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1", held)
		check(t, err)
		resume(held, 1, false)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", held)
		check(t, err)
		runWorkerUntil(t, "SELECT status='cancelled' AND last_error_code='expired' FROM app.mail_deliveries WHERE delivery_id=$1", held)
		if mailSrv.callsFor(daily) != 3 || mailSrv.callsFor(monthly) != 1 || mailSrv.callsFor(held) != 1 {
			t.Fatal("resumption changed the delivery identity or bypassed revocation or expiry")
		}
		if gauge("mail_quota_blocked_deliveries", "daily_quota") != 0 || gauge("mail_quota_blocked_deliveries", "monthly_quota") != 0 {
			t.Fatal("completed or cancelled deliveries still counted as blocked")
		}
	})

	t.Run("other_limits_use_bounded_retries", func(t *testing.T) {
		failed := jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "failed", exhausted: "true"}
		before := collectJobAttempts(t, reader)[failed]
		for _, tc := range []struct{ name, delay, code string }{
			{"unknown_limit", "60", "mail_rate_limited"},
			{"rate_limit_exceeded", "invalid", "mail_rate_limited"},
			{"rate_limit_exceeded", "", "mail_rate_limited"},
		} {
			_, id := createInvitation(t, "limited@example.test")
			_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", id)
			check(t, err)
			mailSrv.queue(id, stubMailAction{status: 429, errorName: tc.name, retryAfter: tc.delay})
			runWorkerUntil(t, `SELECT state='scheduled' OR finalized_at IS NOT NULL
				FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
			expect(t, admin, `SELECT j.state='discarded' AND j.attempt=1 AND d.last_error_code=$2
				FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id, tc.code)
		}
		if collectJobAttempts(t, reader)[failed]-before != 3 {
			t.Fatal("unknown limits and invalid rate hints must still report exhausted jobs")
		}
	})
}
