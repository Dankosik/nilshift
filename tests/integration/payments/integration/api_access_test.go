//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/payments/payenqueue"
	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/payments/internal/app"
	"example.com/backend/tests/integration/payments/internal/svc"
)

func testPaymentsAPIAccess(t *testing.T, cluster *pgtest.Cluster) {
	ctx := t.Context()
	opts := prepareOwner(t, cluster, "payments", payments.LocalMigrations())
	admin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	cfg := app.Config{
		Profile: "local", ListenOn: freePort(t), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 16,
		Postgres: cluster.Config("payments_app"), TenantID: uuid.New().String(), PrincipalID: uuid.New().String(),
	}
	paymentSvc, err := svc.New(openPool(t, "payments", cfg.Postgres))
	check(t, err)
	check(t, paymentSvc.CheckSchema(ctx))
	check(t, paymentSvc.CheckAccess(ctx))
	srv, err := app.Mount(cfg.LocalConfig.LocalConfig, paymentSvc, svc.Actor{TenantID: cfg.TenantID, PrincipalID: cfg.PrincipalID})
	check(t, err)
	api := httptest.NewServer(srv)
	defer api.Close()
	var logs probe.SyncBuffer
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })
	exec := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		check(t, err)
	}
	ready := func(want int) {
		t.Helper()
		result := probe.Get(ctx, api.URL+"/readyz", 4096)
		check(t, result.Err)
		if result.Status != want {
			t.Fatalf("readiness = %d, want %d", result.Status, want)
		}
	}
	counts := func(want int) {
		t.Helper()
		var rows, receipts, jobs int
		check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.payments),
			(SELECT count(*) FROM app.request_receipt), (SELECT count(*) FROM app.river_job)`).Scan(&rows, &receipts, &jobs))
		if rows != want || receipts != want || jobs != want {
			t.Fatalf("payments/receipts/jobs = %d/%d/%d, want %d each", rows, receipts, jobs, want)
		}
	}
	request := func() map[string]any {
		return map[string]any{
			"reservation_id": uuid.New().String(), "order_id": uuid.New().String(),
			"amount_minor": 1250, "currency": "USD", "payment_token": "tok_private_canary",
		}
	}
	start := func(key string, payload map[string]any) (string, func(string)) {
		t.Helper()
		status, body, location := postPayment(t, api.URL, key, payload)
		var accepted payenqueue.Accepted
		check(t, json.Unmarshal(body, &accepted, json.RejectUnknownMembers(true)))
		if status != http.StatusAccepted || location != "/v1/payments/"+accepted.PaymentID ||
			accepted.Status != "pending" || accepted.OrderID != payload["order_id"] || accepted.ReservationID != payload["reservation_id"] {
			t.Fatalf("unexpected payment response %d %+v", status, accepted)
		}
		assertPayment(t, api.URL+location, "pending", "1")
		jobID := func() int64 {
			t.Helper()
			var id int64
			check(t, admin.QueryRow(ctx, `SELECT j.id FROM app.payments p
				JOIN app.request_receipt r USING (tenant_id, principal_id)
				JOIN app.river_job j ON j.args->>'payment_id'=p.payment_id::text
				WHERE p.payment_id=$1 AND p.tenant_id=$2 AND p.principal_id=$3
					AND r.operation='payment.start' AND r.idempotency_key=$4 AND r.response=$5::jsonb
					AND j.kind='payment_settle_v1' AND j.state='available'`,
				accepted.PaymentID, cfg.TenantID, cfg.PrincipalID, key, body).Scan(&id))
			return id
		}
		wantJob := jobID()
		return location, func(url string) {
			t.Helper()
			got, replayed, path := postPayment(t, url, key, payload)
			if got != status || path != location || !bytes.Equal(replayed, body) || jobID() != wantJob {
				t.Fatal("replay changed the accepted response or settlement job")
			}
		}
	}

	ready(http.StatusOK)
	location, first := start(uuid.New().String(), request())
	first(api.URL)
	counts(1)
	exec("REVOKE SELECT (pay_by) ON app.payments FROM payments_app")
	var limited bool
	check(t, paymentSvc.Pool.QueryRow(ctx, `SELECT current_user='payments_app'
		AND NOT has_column_privilege('app.payments','pay_by','SELECT')
		AND has_column_privilege('app.payments','pay_by','INSERT')
		AND NOT has_column_privilege('app.payments','payment_token','SELECT')
		AND NOT has_column_privilege('app.payments','poll_until','SELECT,INSERT,UPDATE')`).Scan(&limited))
	if !limited {
		t.Fatal("unexpected effective application privileges")
	}
	_, second := start(uuid.New().String(), request())
	second(api.URL)
	first(api.URL)
	counts(2)
	ready(http.StatusOK)
	exec("ALTER TABLE app.payments ALTER COLUMN amount_minor TYPE integer")
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = app.Run(startup, cfg)
	cancel()
	if !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup with incompatible payment amount type = %v, want postgres target rejection", err)
	}
	exec("ALTER TABLE app.payments ALTER COLUMN amount_minor TYPE bigint")
	exec(`ALTER TABLE app.payments ALTER COLUMN amount_minor DROP NOT NULL;
		UPDATE app.payments SET amount_minor = NULL;
		ALTER TABLE app.payments ADD CONSTRAINT amount_required NOT NULL amount_minor NOT VALID`)
	if got := probe.Get(ctx, api.URL+location, 4096); got.Err != nil || got.Status != http.StatusInternalServerError {
		t.Fatalf("Get with historical NULL amount = %d, %v", got.Status, got.Err)
	}
	if err := paymentSvc.CheckSchema(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup with historical NULL amount = %v, want postgres target rejection", err)
	}
	exec("UPDATE app.payments SET amount_minor = 1250 WHERE amount_minor IS NULL")
	if err := paymentSvc.CheckSchema(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup before amount constraint validation = %v, want postgres target rejection", err)
	}
	exec("ALTER TABLE app.payments VALIDATE CONSTRAINT amount_required")
	check(t, paymentSvc.CheckSchema(ctx))
	check(t, paymentSvc.CheckAccess(ctx))
	assertPayment(t, api.URL+location, "pending", "1")
	exec("ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey")
	if err := paymentSvc.CheckSchema(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("schema check without receipt key = %v, want postgres target rejection", err)
	}
	exec("ALTER TABLE app.request_receipt ADD PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)")
	_, _, stop := startBackground(t, ctx, func(ctx context.Context) error { return app.Run(ctx, cfg) })
	restarted := "http://" + cfg.ListenOn
	waitReady(t, restarted)
	second(restarted)
	check(t, stop())
	counts(2)
	exec("GRANT SELECT (pay_by) ON app.payments TO payments_app")
	_, err = migrate.Run(ctx, opts)
	check(t, err)
	exec("ALTER TABLE app.payments ALTER COLUMN status DROP DEFAULT")
	if err := paymentSvc.CheckSchema(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Errorf("startup without initial payment status: %v", err)
	}
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("release without initial payment status: %v", err)
	}
	exec("ALTER TABLE app.payments ALTER COLUMN status SET DEFAULT 'pending'")
	check(t, paymentSvc.CheckSchema(ctx))
	exec("ALTER TABLE app.payment_disputes ALTER COLUMN opened_at DROP DEFAULT")
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("release without dispute opening timestamp: %v", err)
	}
	exec("ALTER TABLE app.payment_disputes ALTER COLUMN opened_at SET DEFAULT clock_timestamp()")
	_, err = migrate.Run(ctx, opts)
	check(t, err)
	for _, create := range []string{
		"CREATE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id)",
		"CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id) WHERE status = 'pending'",
		"CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id, payment_id)",
		"CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (order_id, reservation_id)",
		"CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, order_id)",
	} {
		exec("DROP INDEX app.payments_reservation_unique_idx")
		exec(create)
		if err := paymentSvc.CheckSchema(ctx); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("schema check admitted %s: %v", create, err)
		}
		if _, err := migrate.Run(ctx, opts); err == nil {
			t.Fatalf("migration verification admitted %s", create)
		}
	}
	exec("DROP INDEX app.payments_reservation_unique_idx")
	exec("ALTER TABLE app.payments ADD CONSTRAINT payments_reservation_unique_idx UNIQUE (tenant_id, reservation_id) DEFERRABLE")
	if err := paymentSvc.CheckSchema(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("schema check admitted deferrable reservation constraint: %v", err)
	}
	if _, err := migrate.Run(ctx, opts); err == nil {
		t.Fatal("migration verification admitted deferrable reservation constraint")
	}
	exec("ALTER TABLE app.payments DROP CONSTRAINT payments_reservation_unique_idx")
	exec("CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id)")
	check(t, paymentSvc.CheckSchema(ctx))
	_, err = migrate.Run(ctx, opts)
	check(t, err)

	hasReadySignal := func(raw, outcome, cause string) bool {
		t.Helper()
		for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
			if line == "" {
				continue
			}
			var entry map[string]any
			check(t, json.Unmarshal([]byte(line), &entry))
			if entry["phase"] == "ready" && entry["outcome"] == outcome && entry["cause"] == cause {
				return true
			}
		}
		return false
	}
	failedProbe := func(cause string) {
		t.Helper()
		before := len(logs.String())
		ready(http.StatusServiceUnavailable)
		signals := logs.String()[before:]
		if !hasReadySignal(signals, "unavailable", cause) {
			t.Fatalf("missing readiness failure with cause %s", cause)
		}
	}
	key, payload := uuid.New().String(), request()
	exec("REVOKE INSERT (pay_by) ON app.payments FROM payments_app")
	failedProbe("target")
	status, body, path := postPayment(t, api.URL, key, payload)
	if status != http.StatusServiceUnavailable || !bytes.Contains(body, []byte(`"code":"dependency_unavailable"`)) || path != "" {
		t.Fatalf("payment without deadline insert access = %d, want dependency unavailable", status)
	}
	first(api.URL)
	counts(2)
	exec("GRANT INSERT (pay_by) ON app.payments TO payments_app")
	ready(http.StatusOK)
	_, third := start(key, payload)
	third(api.URL)
	counts(3)

	exec("REVOKE SELECT (last_error_code) ON app.payments FROM payments_app")
	if err := paymentSvc.CheckAccess(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("access check without payment review access = %v, want postgres target rejection", err)
	}
	failedProbe("42501")
	first(api.URL)
	get := probe.Get(ctx, api.URL+location, 4096)
	check(t, get.Err)
	if get.Status != http.StatusServiceUnavailable || !bytes.Contains(get.Body, []byte(`"code":"dependency_unavailable"`)) {
		t.Fatalf("payment without review access = %d, want dependency unavailable", get.Status)
	}
	counts(3)
	exec("GRANT SELECT (last_error_code) ON app.payments TO payments_app")
	ready(http.StatusOK)
	assertPayment(t, api.URL+location, "pending", "1")
	first(api.URL)
	counts(3)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := paymentSvc.CheckAccess(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled access check = %v", err)
	}
	signals := logs.String()
	if !hasReadySignal(signals, "canceled", "canceled") {
		t.Fatal("missing canceled readiness signal")
	}
	for _, private := range []string{key, cfg.TenantID, cfg.PrincipalID, "tok_private_canary", "app.payments", "SELECT ", "INSERT ", "permission denied"} {
		if strings.Contains(signals, private) {
			t.Fatal("payment diagnostics disclosed SQL, driver text or request values")
		}
	}
	ready(http.StatusOK)
}
