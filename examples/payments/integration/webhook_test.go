//go:build integration

package integration_test

import (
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

	"example.com/backend/examples/payments"
	"example.com/backend/examples/payments/stripe/webhook"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/stripe"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
)

const webhookSecret = "whsec_fixture"

type webhookFlow struct {
	cluster     *pgtest.Cluster
	db          *pgx.Conn
	app, worker *pgxpool.Pool
	cfg         webhook.Config
	source      stripe.Source
	server      *httptest.Server
	readKey     string
}

func stripeWebhook(t *testing.T, events bool) *webhookFlow {
	t.Helper()
	opts := payments.StripeLocalMigrations()
	if events {
		opts = payments.StripeEventsMigrations()
	}
	return stripeWebhookWithPlan(t, opts)
}

func stripeWebhookWithPlan(t *testing.T, opts migrate.Options) *webhookFlow {
	t.Helper()
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "paystripe", "app,worker")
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
	f.cfg = webhook.Config{
		Server: service.Server{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 5000},
		TLS:    web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
		Stripe: stripe.Config{Source: f.source, SecretFiles: []string{secret}},
	}
	server, err := webhook.Mount(ctx, f.app, f.cfg)
	check(t, err)
	f.server = httptest.NewTLSServer(server)
	t.Cleanup(f.server.Close)
	return f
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
	for _, src := range []stripe.Source{
		{AccountID: "acct_else", Scope: "payments"},
		{AccountID: "acct_shop", Scope: "payments", LiveMode: true},
		{AccountID: "acct_shop", Scope: "other"},
	} {
		cfg := f.cfg
		cfg.Stripe.Source = src
		if _, err := webhook.Mount(ctx, f.app, cfg); err == nil {
			t.Fatalf("mounted mismatched source %v", src)
		}
	}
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
		{"POST", "/webhooks/stripe", "", 400},
		{"POST", "/webhooks/stripe", "whsec_other", 400},
	} {
		req := stripeRequest(t, f.server, tc.method, tc.path, body, tc.key, time.Now())
		resp, err := f.server.Client().Do(req)
		check(t, err)
		check(t, resp.Body.Close())
		if resp.StatusCode != tc.want || resp.Header.Get("Content-Type") != "application/problem+json" || (tc.want == 405 && resp.Header.Get("Allow") != "POST") {
			t.Fatalf("%s %s got %d %v, want %d", tc.method, tc.path, resp.StatusCode, resp.Header, tc.want)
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
}
