//go:build integration

package pgtest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/probe"
)

type webhookDeadlines struct {
	insert, commit time.Time
}

func (d *webhookDeadlines) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	switch {
	case strings.HasPrefix(q.SQL, "INSERT INTO app.webhook_events"):
		d.insert, _ = ctx.Deadline()
	case q.SQL == "commit":
		d.commit, _ = ctx.Deadline()
	}
	return ctx
}

func (*webhookDeadlines) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func CheckWebhookBudget(t *testing.T, source *pgxpool.Pool, r *http.Request, mount func(*pgxpool.Pool) http.Handler) {
	t.Helper()
	var deadlines webhookDeadlines
	cfg := source.Config()
	cfg.ConnConfig.Tracer = &deadlines
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	h := mount(pool)
	w := httptest.NewRecorder()
	end := time.Now().Add(time.Second)
	ctx, cancel := context.WithDeadline(r.Context(), end)
	defer cancel()
	h.ServeHTTP(w, r.WithContext(ctx))
	commit := deadlines.commit.Sub(deadlines.insert)
	response := end.Sub(deadlines.commit)
	if w.Code != http.StatusOK || commit != 550*time.Millisecond || response != 50*time.Millisecond {
		t.Fatalf("signed event: HTTP %d, commit reserve %v, response reserve %v", w.Code, commit, response)
	}
}

func (c *Cluster) WebhookOperator(t *testing.T, admin *pgx.Conn, sourceID string) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner := admin.Config().Database
	cfg := c.Config(owner + "_operator")
	cfg.LockTimeoutMillis = 5000
	cfg.StatementTimeoutMillis = 5000
	login := pgx.Identifier{cfg.User}.Sanitize()
	legacy := "GRANT SELECT, UPDATE (reference) ON app.webhook_events TO " + login + "; GRANT SELECT ON app.webhook_conflicts TO " + login + ";"
	switch owner {
	case "paystripe":
		legacy += "GRANT INSERT ON app.payment_disputes TO " + login + "; GRANT UPDATE (inquiry_count) ON app.payments TO " + login + ";"
	case "invitations":
		legacy += "GRANT UPDATE (hold_reason) ON app.resend_attempts TO " + login + "; GRANT UPDATE (last_error_code) ON app.mail_deliveries TO " + login + ";"
	}
	provisionOperator(t, ctx, admin, cfg, "webhook-operator.sql", legacy)
	_, err := admin.Exec(ctx, "INSERT INTO app.webhook_operators(login,source_id) VALUES($1,$2)", cfg.User, sourceID)
	check(t, err)
	pool, err := postgres.NewOperatorPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func (c *Cluster) JobOperator(t *testing.T, admin *pgx.Conn) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner := admin.Config().Database
	cfg := c.Config(owner + "_cleanup")
	provisionOperator(t, ctx, admin, cfg, "job-cleanup.sql", "")
	pool, err := postgres.NewJobCleanupPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func provisionOperator(t *testing.T, ctx context.Context, admin *pgx.Conn, cfg postgres.Config, script, legacy string) {
	t.Helper()
	password := probe.Password()
	check(t, os.WriteFile(cfg.PasswordFile, password, 0o600))
	login := pgx.Identifier{cfg.User}.Sanitize()
	root, err := repoRoot()
	check(t, err)
	grants, err := os.ReadFile(filepath.Join(root, "deploy", script))
	check(t, err)
	_, err = admin.Exec(ctx, "CREATE ROLE "+login+" LOGIN PASSWORD '"+string(password)+"'; "+legacy+string(grants))
	check(t, err)
}
