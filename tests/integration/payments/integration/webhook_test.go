//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	sdk "github.com/stripe/stripe-go/v87"

	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/payments/stripe/receiver"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
)

const webhookSecret = "whsec_fixture"

type webhookFlow struct {
	cluster             *pgtest.Cluster
	db                  *pgx.Conn
	app, worker, intake *pgxpool.Pool
	cfg                 receiver.Config
	source              stripe.Source
	server              *httptest.Server
	readKey             string
}

func stripeWebhook(t *testing.T, events bool) *webhookFlow {
	t.Helper()
	opts := payments.StripeLocalMigrations()
	if events {
		opts = payments.StripeEventsMigrations()
	}
	f := stripeWebhookWithPlan(t, opts)
	f.serveEndpoint(t)
	return f
}

func stripeWebhookWithPlan(t *testing.T, opts migrate.Options) *webhookFlow {
	t.Helper()
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "paystripe", strings.Join(opts.Roles, ","))
	opts.Config = cluster.Config("paystripe_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	dir := t.TempDir()
	check(t, mtls.Write(dir))
	secret := filepath.Join(dir, "endpoint")
	check(t, os.WriteFile(secret, []byte(webhookSecret), 0o600))
	f := &webhookFlow{
		cluster: cluster,
		db:      connectAdmin(t, ctx, cluster.AdminDSN("paystripe")),
		app:     openPool(t, "paystripe", cluster.Config("paystripe_app")),
		worker:  openWorkerPool(t, "paystripe", cluster.Config("paystripe_worker")),
		readKey: filepath.Join(dir, "reader"),
		source:  stripe.Source{AccountID: "acct_shop", Scope: "payments"},
	}
	check(t, os.WriteFile(f.readKey, []byte("rk_test_reader"), 0o600))
	_, err = f.db.Exec(ctx, "INSERT INTO app.stripe_profile (account_id) VALUES ($1)", f.source.AccountID)
	check(t, err)
	f.cfg = receiver.Config{
		ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 5000,
		TLS:    web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
		Stripe: stripe.Config{Source: f.source, SecretFiles: []string{secret}},
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	f.intake, err = postgres.NewWebhookPool(startup, "paystripe", cluster.Config("paystripe_webhook"))
	check(t, err)
	t.Cleanup(f.intake.Close)
	return f
}

func (f *webhookFlow) serveEndpoint(t *testing.T) {
	t.Helper()
	server, err := receiver.Mount(t.Context(), f.intake, f.cfg)
	check(t, err)
	f.server = httptest.NewTLSServer(server)
	t.Cleanup(f.server.Close)
}

func stripeBody(id, status, intent string) string {
	return fmt.Sprintf(`{ "id":%q, "type":"v1.payment_intent.%s", "object":"v2.core.event", "livemode":false,
		"created":"2026-03-09T13:00:28.435Z", "related_object":{"type":"payment_intent","id":%q} }`, id, status, intent)
}

func stripeRequest(t *testing.T, server *httptest.Server, method, path, body, key string, stamp time.Time) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, strings.NewReader(body))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		signed := sdk.GenerateTestSignedPayload(&sdk.UnsignedPayload{Payload: []byte(body), Secret: key, Timestamp: stamp})
		req.Header.Set("Stripe-Signature", signed.Header)
	}
	return req
}

func (f *webhookFlow) post(t *testing.T, body string) {
	t.Helper()
	req := stripeRequest(t, f.server, http.MethodPost, "/webhooks/stripe", body, webhookSecret, time.Now())
	resp, err := f.server.Client().Do(req)
	check(t, err)
	check(t, resp.Body.Close())
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("signed webhook status=%d headers=%v", resp.StatusCode, resp.Header)
	}
}

func TestStripeWebhookIngress(t *testing.T) {
	f := stripeWebhook(t, false)
	ctx := t.Context()
	if _, err := receiver.Mount(ctx, f.app, f.cfg); err == nil {
		t.Fatal("public endpoint accepted the API role")
	}
	defaultScope := f.cfg
	defaultScope.Stripe.Source.Scope = ""
	if _, err := receiver.Mount(ctx, f.intake, defaultScope); err != nil {
		t.Fatalf("empty scope rejected on valid webhook role: %v", err)
	}
	for _, src := range []stripe.Source{
		{AccountID: "acct_else", Scope: "payments"},
		{AccountID: "acct_shop", Scope: "payments", LiveMode: true},
		{AccountID: "acct_shop", Scope: "other"},
	} {
		cfg := f.cfg
		cfg.Stripe.Source = src
		if _, err := receiver.Mount(ctx, f.intake, cfg); err == nil {
			t.Fatalf("mounted mismatched source %v", src)
		}
	}
	v, err := receiver.Prepare(f.cfg.Stripe)
	check(t, err)
	endpoint, err := receiver.Endpoint(ctx, f.intake, v, f.cfg.MaxBytes, postgres.DefaultWriteBudget().CommitReserve)
	check(t, err)
	tls, err := web.PrepareTLS(f.cfg.TLS)
	check(t, err)
	root, err := web.New(f.cfg.Server, endpoint, tls, web.WithoutProbes())
	check(t, err)
	direct := httptest.NewTLSServer(root)
	t.Cleanup(direct.Close)
	body := stripeBody("evt_initial", "succeeded", "pi_order")
	for _, tc := range []struct {
		method, path, key string
		want              int
	}{
		{"GET", "/v1/payments/10000000-0000-4000-8000-000000000001", webhookSecret, 404},
		{"POST", "/v1/payments", webhookSecret, 404},
		{"GET", "/livez", "", 404},
		{"GET", "/readyz", "", 404},
		{"GET", "/webhooks/stripe", webhookSecret, 405},
		{"POST", "/webhooks/%73tripe", webhookSecret, 404},
		{"POST", "/webhooks//stripe", webhookSecret, 404},
		{"POST", "/webhooks/stripe?test", webhookSecret, 404},
		{"POST", "/webhooks/stripe?", webhookSecret, 404},
		{"POST", "/webhooks/stripe", "", 400},
		{"POST", "/webhooks/stripe", "whsec_other", 400},
	} {
		for name, server := range map[string]*httptest.Server{"Mount": f.server, "Endpoint": direct} {
			req := stripeRequest(t, server, tc.method, tc.path, body, tc.key, time.Now())
			resp, err := server.Client().Transport.RoundTrip(req)
			check(t, err)
			check(t, resp.Body.Close())
			if resp.StatusCode != tc.want || resp.Header.Get("Content-Type") != "application/problem+json" || (tc.want == 405 && resp.Header.Get("Allow") != "POST") {
				t.Fatalf("%s %s %s got %d %v, want %d", name, tc.method, tc.path, resp.StatusCode, resp.Header, tc.want)
			}
		}
	}
	var empty bool
	check(t, f.db.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.webhook_events) AND NOT EXISTS(TABLE app.river_job)
		AND NOT EXISTS(TABLE app.payments)`).Scan(&empty))
	if !empty {
		t.Fatal("rejected webhook wrote data")
	}
	f.post(t, body)
	var pending bool
	check(t, f.db.QueryRow(ctx, `SELECT e.state='pending' AND e.source_id='stripe:test:acct_shop:payments'
		AND j.kind='webhook_v1' AND j.args=jsonb_build_object('receipt_id',e.id)
		FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
		WHERE e.provider_event_id='evt_initial'`).Scan(&pending))
	if !pending {
		t.Fatal("missing bound notification job")
	}
	for _, query := range []string{
		"INSERT INTO app.payments(payment_id) VALUES(gen_random_uuid())",
		"UPDATE app.river_job SET kind='stripe_settle_v1' WHERE kind='webhook_v1'",
		"INSERT INTO app.river_job(kind,queue,args,max_attempts) VALUES('stripe_settle_v1','stripe_payments','{}',1)",
		"INSERT INTO app.river_job(kind,queue,args,max_attempts) VALUES('webhook_v1','stripe_payments','{}',1)",
	} {
		if _, err := f.intake.Exec(ctx, query); !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("unexpected intake permission for %s: %v", query, err)
		}
	}
	if _, err := f.app.Exec(ctx, "SELECT id FROM app.webhook_events"); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("API can read signed receipts: %v", err)
	}
	if _, err := f.intake.Exec(ctx, "UPDATE app.webhook_events SET river_job_id=river_job_id+1 WHERE provider_event_id='evt_initial'"); err == nil || !strings.Contains(err.Error(), "webhook transition denied") {
		t.Fatalf("webhook login reassigned bound river_job_id: %v", err)
	}
	_, err = f.intake.Exec(ctx, "UPDATE app.webhook_events SET state='blocked', blocked_reason='conflict' WHERE provider_event_id='evt_initial'")
	check(t, err)
	if _, err := f.intake.Exec(ctx, "UPDATE app.webhook_events SET state='pending', blocked_reason=NULL WHERE provider_event_id='evt_initial'"); err == nil || !strings.Contains(err.Error(), "webhook transition denied") {
		t.Fatalf("webhook login cleared blocked receipt: %v", err)
	}
	_, err = f.db.Exec(ctx, "INSERT INTO app.river_job(kind,queue,args,max_attempts) VALUES('stripe_settle_v1','stripe_payments','{}',1)")
	check(t, err)
	var hidden, visible int
	check(t, f.intake.QueryRow(ctx, "SELECT count(*) FROM app.river_job WHERE kind='stripe_settle_v1'").Scan(&hidden))
	check(t, f.worker.QueryRow(ctx, "SELECT count(*) FROM app.river_job WHERE kind='stripe_settle_v1'").Scan(&visible))
	if hidden != 0 || visible != 1 {
		t.Fatalf("RLS job visibility intake=%d worker=%d, want 0 and 1", hidden, visible)
	}
	opts := payments.StripeLocalMigrations()
	opts.Config = f.cluster.Config("paystripe_migrator")
	for _, drift := range []struct {
		change, restore string
		checkDedicated  bool
	}{
		{
			change:  "GRANT INSERT(payment_id) ON app.payments TO paystripe_webhook",
			restore: "REVOKE INSERT(payment_id) ON app.payments FROM paystripe_webhook",
		},
		{
			change:  "GRANT TRUNCATE ON app.river_job TO paystripe_webhook",
			restore: "REVOKE TRUNCATE ON app.river_job FROM paystripe_webhook",
		},
		{
			change:  "GRANT TRIGGER ON app.stripe_profile TO paystripe_webhook",
			restore: "REVOKE TRIGGER ON app.stripe_profile FROM paystripe_webhook",
		},
		{
			change:         "GRANT SELECT ON app.webhook_events TO paystripe_app",
			restore:        "REVOKE SELECT ON app.webhook_events FROM paystripe_app",
			checkDedicated: true,
		},
		{
			change:         "GRANT SELECT ON app.webhook_operators TO paystripe_webhook",
			restore:        "REVOKE SELECT ON app.webhook_operators FROM paystripe_webhook",
			checkDedicated: true,
		},
		{
			change:  "ALTER POLICY webhook_jobs ON app.river_job USING (true)",
			restore: "ALTER POLICY webhook_jobs ON app.river_job USING (kind='webhook_v1' AND queue='webhook')",
		},
		{
			change:  "ALTER POLICY webhook_jobs ON app.river_job WITH CHECK (true)",
			restore: "DROP POLICY webhook_jobs ON app.river_job; CREATE POLICY webhook_jobs ON app.river_job AS RESTRICTIVE TO paystripe_webhook USING (kind='webhook_v1' AND queue='webhook')",
		},
		{
			change:  "DROP POLICY river_access ON app.river_job",
			restore: "CREATE POLICY river_access ON app.river_job USING (true)",
		},
	} {
		_, err := f.db.Exec(ctx, drift.change)
		check(t, err)
		if drift.checkDedicated {
			var ok bool
			check(t, f.db.QueryRow(ctx, schema.VerifyDedicatedRecoverySQL).Scan(&ok))
			if ok {
				t.Fatalf("VerifyDedicatedRecoverySQL accepted %s", drift.change)
			}
		}
		if _, err := receiver.Endpoint(ctx, f.intake, v, f.cfg.MaxBytes, postgres.DefaultWriteBudget().CommitReserve); err == nil {
			t.Fatalf("receiver accepted %s", drift.change)
		}
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("migration after %s: %v", drift.change, err)
		}
		_, err = f.db.Exec(ctx, drift.restore)
		check(t, err)
	}
	_, err = migrate.Run(ctx, opts)
	check(t, err)
	_, err = receiver.Mount(ctx, f.intake, f.cfg)
	check(t, err)
	t.Run("write_budget", func(t *testing.T) {
		body := stripeBody("evt_budget", "succeeded", "pi_order")
		r := stripeRequest(t, f.server, http.MethodPost, receiver.Path, body, webhookSecret, time.Now())
		pgtest.CheckWebhookBudget(t, f.intake, r, func(pool *pgxpool.Pool) http.Handler {
			h, err := receiver.Mount(t.Context(), pool, f.cfg)
			check(t, err)
			return h
		})
	})
}
