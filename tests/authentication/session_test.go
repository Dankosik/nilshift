//go:build integration

package authentication_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/tests/fixtures/pgtest"
)

func (s authSuite) testSessionReturns503AfterPoolWaitExpires(t *testing.T) {
	f := s.setup(t)
	cfg := f.pool.Config().Copy()
	cfg.MaxConns = 1
	rep, pool := f.withPool(t, cfg)
	c := f.login(t, "device-a")
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	short, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	w := expect(t, rep, get(session, c).WithContext(short), http.StatusServiceUnavailable)
	if len(w.Result().Cookies()) != 0 {
		t.Fatalf("session pool wait set %d cookies", len(w.Result().Cookies()))
	}
	conn.Release()
	checkSession(t, rep, c)
}

func (s authSuite) testSessionSchemaConstraintsAndPrivileges(t *testing.T) {
	ctx := t.Context()
	pool := pgtest.Pool(t, s.dsn)
	pgtest.Apply(t, pool, "internal/platform/identity/browser/schema.sql")

	_, err := pool.Exec(ctx, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		VALUES (sha256('nil-account'::bytea), '00000000-0000-0000-0000-000000000000', 'https://issuer.example', 'portal', 'u', 'sid',
		        clock_timestamp()+interval '1 minute', clock_timestamp()+interval '1 minute')`)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.CheckViolation {
		t.Fatalf("nil account_id insert = %v, want check violation 23514", err)
	}

	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]
	t.Run("unrelated_role_denied", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_ = tx.Rollback(cleanCtx)
		}()
		role := "outsider_" + uuid.New().String()[:8]
		if _, err := tx.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+"; SET LOCAL ROLE "+role); err != nil {
			t.Fatal(err)
		}
		for _, query := range []string{
			"SELECT cookie_hash FROM identity_sessions",
			"SELECT sid FROM identity_session_revocations",
		} {
			if _, err := tx.Exec(ctx, "SAVEPOINT sp"); err != nil {
				t.Fatal(err)
			}
			_, err := tx.Exec(ctx, query)
			if denied, ok := errors.AsType[*pgconn.PgError](err); !ok || denied.Code != pgerrcode.InsufficientPrivilege {
				t.Fatalf("%s returned %v, want insufficient_privilege", query, err)
			}
			if _, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT sp"); err != nil {
				t.Fatal(err)
			}
		}
	})

	role := schema + "_ready_app"
	if _, err := pool.Exec(ctx, "CREATE ROLE "+role+
		"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT, INSERT, UPDATE, DELETE ON identity_sessions, identity_session_revocations TO "+role); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := pool.Exec(cleanCtx, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Errorf("drop role %s: %v", role, err)
		}
	})
	roleCfg := pool.Config().Copy()
	roleCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+role)
		return err
	}
	rolePool, err := pgxpool.NewWithConfig(ctx, roleCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rolePool.Close)
	if err := browser.CheckAccess(ctx, rolePool); err != nil {
		t.Fatalf("CheckAccess failed with all required browser grants: %v", err)
	}
	for _, table := range []string{"identity_sessions", "identity_session_revocations"} {
		for _, priv := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
			t.Run(table+"/"+priv, func(t *testing.T) {
				subCtx := t.Context()
				if _, err := pool.Exec(subCtx, "REVOKE "+priv+" ON "+table+" FROM "+role); err != nil {
					t.Fatal(err)
				}
				restored := false
				t.Cleanup(func() {
					if restored {
						return
					}
					cleanCtx, cancel := cleanupContext(t)
					defer cancel()
					if _, err := pool.Exec(cleanCtx, "GRANT "+priv+" ON "+table+" TO "+role); err != nil {
						t.Errorf("restore %s on %s for %s: %v", priv, table, role, err)
					}
				})
				if browser.CheckAccess(subCtx, rolePool) == nil {
					t.Fatalf("CheckAccess succeeded after revoking %s on %s", priv, table)
				}
				if _, err := pool.Exec(subCtx, "GRANT "+priv+" ON "+table+" TO "+role); err != nil {
					t.Fatal(err)
				}
				restored = true
				if err := browser.CheckAccess(subCtx, rolePool); err != nil {
					t.Fatalf("CheckAccess failed after restoring %s on %s: %v", priv, table, err)
				}
			})
		}
	}
}

func (s authSuite) testPruneSkipsLockedRowsAndDeletesInBatches(t *testing.T) {
	f := s.setup(t)
	ctx := t.Context()
	cfg := f.pool.Config().Copy()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "75ms"
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "250ms"
	rep, repPool := f.withPool(t, cfg)

	live := f.login(t, "live")
	f.exec(t, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		SELECT sha256(('s' || g)::bytea), gen_random_uuid(), $1, $2, 'u', 'sid',
		       clock_timestamp()-interval '1 minute', clock_timestamp()-interval '1 minute'
		FROM generate_series(1, 1005) g`, f.idp.Issuer, f.cfg.ClientID)

	hold, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = hold.Rollback(cleanCtx)
	}()
	if _, err := hold.Exec(ctx, "SELECT 1 FROM identity_sessions WHERE cookie_hash=sha256('s1'::bytea) FOR UPDATE"); err != nil {
		t.Fatal(err)
	}

	if n, _, err := browser.PreviewExpiredSessions(ctx, repPool); err != nil || n != 1005 {
		t.Fatalf("preview with a locked row = %d, %v", n, err)
	}
	if n, err := browser.PruneExpiredSessions(ctx, repPool); err != nil || n != 1004 {
		t.Fatalf("PruneExpiredSessions with locked expired row = %d, %v", n, err)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 2)
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := browser.PruneExpiredSessions(ctx, repPool); err != nil || n != 1 {
		t.Fatalf("PruneExpiredSessions after unlock = %d, %v", n, err)
	}
	if n, err := browser.PruneExpiredSessions(ctx, repPool); err != nil || n != 0 {
		t.Fatalf("repeated PruneExpiredSessions = %d, %v", n, err)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	checkSession(t, rep, live)

	t.Run("pending touch after deletion", func(t *testing.T) {
		ready, resume := make(chan struct{}), make(chan struct{})
		cfg := f.pool.Config().Copy()
		cfg.PrepareConn = func(ctx context.Context, _ *pgx.Conn) (bool, error) {
			close(ready)
			select {
			case <-resume:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		peer, _ := f.withPool(t, cfg)
		release := sync.OnceFunc(func() { close(resume) })
		var wg sync.WaitGroup
		defer func() {
			release()
			wg.Wait()
		}()
		var status int
		wg.Go(func() {
			status = send(peer, post(confirm, live, `{"value":1}`)).Code
		})
		select {
		case <-ready:
		case <-time.After(3 * time.Second):
			t.Fatal("protected request never reached session storage")
		}
		f.exec(t, "UPDATE identity_sessions SET idle_until=statement_timestamp()")
		if n, err := browser.PruneExpiredSessions(ctx, repPool); err != nil || n != 1 {
			t.Fatalf("cleanup during pending touch = %d, %v", n, err)
		}
		release()
		wg.Wait()
		if status != http.StatusUnauthorized {
			t.Fatalf("pending touch after deletion returned %d", status)
		}
		f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	})
}
