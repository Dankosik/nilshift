//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/internal/handler"
	"example.com/backend/tests/integration/invitations/internal/svc"
)

type invitationTrace struct {
	mu           sync.Mutex
	insert       time.Time
	commit       time.Time
	read         time.Time
	pid          uint32
	expireInsert bool
	onRollback   func()
}

func (tr *invitationTrace) reset() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.insert = time.Time{}
	tr.commit = time.Time{}
	tr.read = time.Time{}
	tr.pid = 0
}

func (tr *invitationTrace) setExpireInsert(v bool) {
	tr.mu.Lock()
	tr.expireInsert = v
	tr.mu.Unlock()
}

func (tr *invitationTrace) setOnRollback(fn func()) {
	tr.mu.Lock()
	tr.onRollback = fn
	tr.mu.Unlock()
}

type traceSnapshot struct {
	insert time.Time
	commit time.Time
	read   time.Time
	pid    uint32
}

func (tr *invitationTrace) snapshot() traceSnapshot {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return traceSnapshot{
		insert: tr.insert,
		commit: tr.commit,
		read:   tr.read,
		pid:    tr.pid,
	}
}

func (tr *invitationTrace) TraceQueryStart(ctx context.Context, c *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	var fn func()
	tr.mu.Lock()
	switch {
	case strings.HasPrefix(q.SQL, "INSERT INTO app.invitations"):
		tr.insert, _ = ctx.Deadline()
		tr.pid = c.PgConn().PID()
	case q.SQL == "commit":
		tr.commit, _ = ctx.Deadline()
	case q.SQL == "rollback":
		fn = tr.onRollback
	case strings.HasPrefix(q.SQL, "SELECT i.id, i.email"):
		tr.read, _ = ctx.Deadline()
	}
	tr.mu.Unlock()
	if fn != nil {
		fn()
	}
	return ctx
}

func (tr *invitationTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	tr.mu.Lock()
	shouldBlock := tr.expireInsert && !tr.insert.IsZero() && q.CommandTag.Insert()
	tr.mu.Unlock()
	if shouldBlock {
		<-ctx.Done()
	}
}

type pgDiagnosticEvent struct {
	Msg         string `json:"msg"`
	Phase       string `json:"phase"`
	Outcome     string `json:"outcome"`
	Cause       string `json:"cause"`
	OpRef       string `json:"op_ref"`
	Duration    int64  `json:"duration"`
	EmptyWaitMs int64  `json:"empty_wait_ms"`
	Max         int    `json:"max"`
	Acquired    int    `json:"acquired"`
}

type invitationsDBSuite struct {
	site  *invitationSite
	logs  *probe.SyncBuffer
	base  *pgxpool.Pool
	db    *pgxpool.Pool
	trace *invitationTrace
	inv   svc.Invitations
	actor svc.Actor
}

func newInvitationsDBSuite(t *testing.T) *invitationsDBSuite {
	t.Helper()
	site := newSite(t)
	logs := captureLogs(t)
	base := site.App
	cfg := base.Config()
	cfg.MaxConns = 1
	trace := &invitationTrace{}
	cfg.ConnConfig.Tracer = trace
	db, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal("traced pool configuration failed")
	}
	t.Cleanup(db.Close)
	inv := svc.Invitations{DB: db}
	if err := inv.Checks().Access(t.Context()); err != nil {
		t.Fatal("application login not ready")
	}
	return &invitationsDBSuite{
		site:  site,
		logs:  logs,
		base:  base,
		db:    db,
		trace: trace,
		inv:   inv,
		actor: svc.Actor{TenantID: site.team, PrincipalID: site.account},
	}
}

func newSingleSlot(t *testing.T, cfg postgres.Config, tr pgx.QueryTracer) *pgxpool.Pool {
	t.Helper()
	cfg.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	basePool, err := postgres.NewPool(ctx, "invitations", cfg)
	check(t, err)
	pCfg := basePool.Config()
	basePool.Close()
	pCfg.ConnConfig.Tracer = tr
	pool, err := pgxpool.NewWithConfig(t.Context(), pCfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))
	return pool
}

func (s *invitationsDBSuite) seedMember(t *testing.T) svc.Actor {
	t.Helper()
	a := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	_, err := s.site.Admin.Exec(t.Context(), `INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
		VALUES ($1, $2, true, true, true)`, a.TenantID, a.PrincipalID)
	check(t, err)
	return a
}

func (s *invitationsDBSuite) execAdmin(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := s.site.Admin.Exec(t.Context(), sql, args...)
	check(t, err)
}

func (s *invitationsDBSuite) cleanupAdmin(t *testing.T, sql string, args ...any) {
	t.Helper()
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		if _, err := s.site.Admin.Exec(cleanCtx, sql, args...); err != nil {
			t.Errorf("restore invitations database: %v", err)
		}
	})
}

func (s *invitationsDBSuite) expectTimeout(t *testing.T, budget time.Duration) {
	t.Helper()
	ctx := t.Context()
	initial := s.site.countNow(t)
	s.trace.reset()
	create, err := web.Protect(nil, handler.Routes(&handler.ServiceContext{
		MaxBytes: 4096, Create: s.inv.Create,
		Authorize: func(context.Context, svc.Action) (svc.Actor, error) { return s.actor, nil },
	}))
	check(t, err)
	parent, stop := context.WithTimeout(ctx, budget)
	defer stop()
	req := httptest.NewRequestWithContext(parent, "POST", "/v1/invitations", strings.NewReader(`{"email":"guest@example.test"}`))
	req.Header.Set("Content-Type", "application/json")
	key := uuid.New().String()
	req.Header.Set("Idempotency-Key", fmt.Sprintf("%q", key))
	out := httptest.NewRecorder()
	create.ServeHTTP(out, req)
	if out.Code != 504 || parent.Err() != nil {
		t.Fatalf("want HTTP 504 with live parent, got %d (%v)", out.Code, parent.Err())
	}
	snap := s.trace.snapshot()
	var unchanged bool
	if !strings.Contains(out.Body.String(), `"code":"timeout"`) || out.Header().Get("Location") != "" || !snap.commit.IsZero() ||
		s.base.QueryRow(ctx, `SELECT count(*)=$1 AND NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$2)
			FROM app.invitations`, initial, key).Scan(&unchanged) != nil || !unchanged {
		t.Fatal("pre-commit timeout disclosed a result, attempted commit or changed persisted rows")
	}
}

func parsePGDiagnosticEvents(raw, opRef string) []pgDiagnosticEvent {
	var out []pgDiagnosticEvent
	for line := range strings.Lines(raw) {
		var ev pgDiagnosticEvent
		if json.Unmarshal([]byte(line), &ev) == nil && ev.Msg == "invitations postgres" && (opRef == "" || ev.OpRef == opRef) {
			out = append(out, ev)
		}
	}
	return out
}

func assertPoolDiagnostic(t *testing.T, raw, phase, outcome, cause string, maxConns, acquired int) {
	t.Helper()
	for _, ev := range parsePGDiagnosticEvents(raw, "") {
		if ev.Phase == phase && ev.Outcome == outcome && ev.Cause == cause &&
			ev.Max == maxConns && ev.Acquired == acquired {
			return
		}
	}
	t.Fatalf("missing pool diagnostic phase=%s outcome=%s cause=%s max=%d acquired=%d", phase, outcome, cause, maxConns, acquired)
}

func findPGPhase(t *testing.T, events []pgDiagnosticEvent, phase, wantOutcome string) (pgDiagnosticEvent, time.Duration) {
	t.Helper()
	for _, ev := range events {
		if ev.Phase == phase && ev.Outcome == wantOutcome {
			return ev, time.Duration(ev.Duration)
		}
	}
	t.Fatalf("missing phase=%s outcome=%s in events %+v", phase, wantOutcome, events)
	return pgDiagnosticEvent{}, 0
}

func TestInvitationsDatabase(t *testing.T) {
	s := newInvitationsDBSuite(t)
	t.Run("acquire", s.testAcquire)
	t.Run("readMembership", s.testReadMembership)
	t.Run("beforeCommit", s.testBeforeCommit)
	t.Run("reserves", s.testReserves)
	t.Run("phaseDurations", s.testPhaseDurations)
	t.Run("ownership", s.testOwnership)
}

func TestMailSourceReader(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")
	cluster.ProvisionReader(t, "invitations", "invitation_mail_source")
	admin := connectConn(t, cluster.AdminDSN("invitations"))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool, err := postgres.NewReaderPool(ctx, "invitations", cluster.Config("invitations_reader"))
	check(t, err)
	defer pool.Close()
	inv := svc.Invitations{DB: pool}
	logs := captureLogs(t)
	check(t, postgres.CheckReaderAccess(ctx, pool, "invitation_mail_source"))
	check(t, inv.CheckMailSource(ctx))
	id := uuid.NewV7().String()
	app := openPool(t, "invitations", cluster.Config("invitations_app"))
	_, err = app.Exec(ctx, "INSERT INTO app.invitations (team_id,id,created_by,email) VALUES (gen_random_uuid(),$1,gen_random_uuid(),'mail@example.test')", id)
	check(t, err)
	src, err := inv.MailSource(ctx, id)
	if err != nil || src.ID != id || src.Email != "mail@example.test" || src.AccessRevoked {
		t.Fatalf("active invitation unavailable: %v", err)
	}
	_, err = admin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
	check(t, err)
	src, err = inv.MailSource(ctx, id)
	if err != nil || !src.AccessRevoked || src.Email != "" {
		t.Fatalf("revoked recipient was not withheld: %v", err)
	}
	for _, query := range []string{
		"SELECT email FROM app.invitations",
		"SELECT response FROM app.request_receipt",
		"SELECT args FROM app.river_job",
		"UPDATE app.invitation_mail_source SET access_revoked=false",
		"DELETE FROM app.invitation_mail_source",
		"CREATE TABLE app.unexpected(id int)",
	} {
		if _, err := pool.Exec(ctx, query); !postgres.IsInsufficientPrivilege(err) {
			t.Errorf("expected permission denial for %s: %v", query, err)
		}
	}
	out, err := cluster.Migration(t, "../events", "invitations").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "applied=0" {
		t.Fatalf("recheck after reader deployment: %v %s", err, out)
	}
	_, err = admin.Exec(ctx, "GRANT SELECT(email) ON app.invitations TO invitations_reader")
	check(t, err)
	if !errors.Is(postgres.CheckReaderAccess(ctx, pool, "invitation_mail_source"), postgres.ErrTarget) {
		t.Fatal("reader accepted a direct table grant")
	}
	_, err = admin.Exec(ctx, "REVOKE SELECT(email) ON app.invitations FROM invitations_reader; REVOKE SELECT ON app.invitation_mail_source FROM invitations_reader")
	check(t, err)
	before := logs.String()
	err = inv.CheckMailSource(ctx)
	_, readErr := inv.MailSource(ctx, id)
	_, grantErr := admin.Exec(ctx, "GRANT SELECT ON app.invitation_mail_source TO invitations_reader")
	check(t, grantErr)
	if !errors.Is(readErr, svc.ErrDependencyUnavailable) || errors.Is(readErr, svc.ErrSourceUnavailable) {
		t.Fatalf("mail data read = %v, want database dependency failure", readErr)
	}
	if !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("mail source access error = %v", err)
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(logs.String(), before), "ready", "unavailable", "42501", 8, 0)
	before = logs.String()
	check(t, inv.CheckMailSource(ctx))
	assertPoolDiagnostic(t, strings.TrimPrefix(logs.String(), before), "ready", "ok", "none", 8, 0)

	oteltest.IsolateGlobals(t)
	profile := pgapi.Profile{
		Owner: "invitations", ServiceName: "invitations-reader", StartupTimeout: 5 * time.Second,
		Role: pgapi.Reader, ReaderView: "invitation_mail_source",
	}
	cfg := pgapi.LocalConfig{
		Profile: "local", ListenOn: freeAddress(t), TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 4,
		Postgres: cluster.Config("invitations_reader"),
	}
	denied := errors.New("extra access denied")
	var blocked atomic.Bool
	blocked.Store(true)
	mount := func(_ *http.ServeMux, p *pgxpool.Pool, _ pgapi.LocalConfig, _ *proc.Scope) (postgres.Checks, error) {
		return postgres.Checks{
			Schema: (svc.Invitations{DB: p}).CheckMailSource,
			Access: func(context.Context) error {
				if blocked.Load() {
					return denied
				}
				return nil
			},
		}, nil
	}
	startCtx, stopStart := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopStart()
	if err := pgapi.RunLocal(startCtx, profile, cfg, mount); !errors.Is(err, denied) {
		t.Fatalf("reader startup with failing extra access = %v, want %v", err, denied)
	}
	blocked.Store(false)
	readerCtx, cancelReader := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelReader()
	serveCtx, stopServe := context.WithCancel(readerCtx)
	defer stopServe()
	done := make(chan error, 1)
	go func() { done <- pgapi.RunLocal(serveCtx, profile, cfg, mount) }()
	base := "http://" + cfg.ListenOn
	if _, err := backoff.Retry(readerCtx, func() (struct{}, error) {
		got := probe.Get(readerCtx, base+"/readyz", 4096)
		if got.Err != nil || got.Status != http.StatusOK {
			return struct{}{}, errors.New("not ready")
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(5*time.Second)); err != nil {
		stopServe()
		t.Fatalf("reader never became ready: %v (serve=%v)", err, <-done)
	}
	for _, step := range []struct {
		sql  string
		want int
	}{
		{"GRANT SELECT(email) ON app.invitations TO invitations_reader", http.StatusServiceUnavailable},
		{"REVOKE SELECT(email) ON app.invitations FROM invitations_reader", http.StatusOK},
		{"REVOKE USAGE ON SCHEMA app FROM invitations_reader", http.StatusServiceUnavailable},
		{"GRANT USAGE ON SCHEMA app TO invitations_reader", http.StatusOK},
		{"GRANT CREATE ON SCHEMA app TO invitations_reader", http.StatusServiceUnavailable},
		{"REVOKE CREATE ON SCHEMA app FROM invitations_reader", http.StatusOK},
		{"GRANT USAGE ON SCHEMA migrations TO invitations_reader", http.StatusServiceUnavailable},
		{"REVOKE USAGE ON SCHEMA migrations FROM invitations_reader", http.StatusOK},
		{"GRANT CREATE ON SCHEMA migrations TO invitations_reader", http.StatusServiceUnavailable},
		{"REVOKE CREATE ON SCHEMA migrations FROM invitations_reader", http.StatusOK},
	} {
		_, err = admin.Exec(readerCtx, step.sql)
		check(t, err)
		if got := probe.Get(readerCtx, base+"/readyz", 4096); got.Err != nil || got.Status != step.want {
			t.Errorf("reader readyz after %s = %d, %v, want %d", step.sql, got.Status, got.Err, step.want)
		}
	}
	blocked.Store(true)
	if got := probe.Get(readerCtx, base+"/readyz", 4096); got.Err != nil || got.Status != http.StatusServiceUnavailable {
		stopServe()
		t.Fatalf("reader readyz with failing extra access = %d, %v (serve=%v)", got.Status, got.Err, <-done)
	}
	stopServe()
	check(t, <-done)
}

func (s *invitationsDBSuite) testAcquire(t *testing.T) {
	lease, err := s.db.Acquire(t.Context())
	if err != nil {
		t.Fatal("could not reserve the only slot")
	}
	defer lease.Release()
	beforeLogs := s.logs.String()
	before := s.db.Stat().CanceledAcquireCount()
	s.expectTimeout(t, 625*time.Millisecond)
	if s.db.Stat().CanceledAcquireCount() <= before || !s.trace.snapshot().insert.IsZero() {
		t.Fatal("expected blocked acquisition without SQL")
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), beforeLogs), "acquire", "timeout", "deadline", 1, 1)
}

func (s *invitationsDBSuite) testReadMembership(t *testing.T) {
	cfg := s.site.Cluster.Config("invitations_app")
	cfg.LockTimeoutMillis = 2000
	cfg.StatementTimeoutMillis = 3000
	pool := newSingleSlot(t, cfg, nil)
	inv := svc.Invitations{DB: pool}
	ctx := t.Context()
	read := func() {
		t.Helper()
		m, err := inv.ReadMembership(ctx, s.actor)
		if err != nil || !m.Allows(svc.CreateInvitation) || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("read membership: %+v, %v, held: %d", m, err, pool.Stat().AcquiredConns())
		}
	}

	before := s.logs.String()
	lease, err := pool.Acquire(ctx)
	check(t, err)
	m, err := inv.ReadMembership(ctx, s.actor)
	lease.Release()
	if m != (svc.Membership{}) || !errors.Is(err, svc.ErrSourceUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("occupied pool: %+v, %v", m, err)
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), before), "acquire", "unavailable", "deadline", 1, 1)
	read()

	before = s.logs.String()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	m, err = inv.ReadMembership(canceled, s.actor)
	if m != (svc.Membership{}) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled membership: %+v, %v", m, err)
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), before), "acquire", "canceled", "canceled", 1, 0)
	read()

	before = s.logs.String()
	tx, err := s.site.Admin.Begin(ctx)
	check(t, err)
	_, err = tx.Exec(ctx, "LOCK TABLE app.team_members IN ACCESS EXCLUSIVE MODE")
	check(t, err)
	m, err = inv.ReadMembership(ctx, s.actor)
	check(t, postgres.Rollback(ctx, tx))
	if m != (svc.Membership{}) || !errors.Is(err, svc.ErrSourceTimeout) || !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("blocked membership: %+v, source timeout: %t, deadline exceeded: %t, parent: %v",
			m, errors.Is(err, svc.ErrSourceTimeout), errors.Is(err, context.DeadlineExceeded), ctx.Err())
	}
	events := parsePGDiagnosticEvents(strings.TrimPrefix(s.logs.String(), before), "")
	if ev, _ := findPGPhase(t, events, "membership", "timeout"); ev.Cause != "deadline" {
		t.Fatalf("blocked membership cause: %s", ev.Cause)
	}
	read()
}

func (s *invitationsDBSuite) testBeforeCommit(t *testing.T) {
	beforeLogs := s.logs.String()
	s.trace.setExpireInsert(true)
	defer s.trace.setExpireInsert(false)
	s.expectTimeout(t, 950*time.Millisecond)
	if s.trace.snapshot().insert.IsZero() {
		t.Fatal("expected a successful INSERT before expiration")
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), beforeLogs), "before_commit", "timeout", "deadline", 1, 0)
}

func (s *invitationsDBSuite) testReserves(t *testing.T) {
	const recipient = "guest@example.test"
	ctx := t.Context()
	beforeLogs := s.logs.String()
	s.trace.reset()
	bounded, finish := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer finish()
	end, _ := bounded.Deadline()
	created, outcome, err := s.inv.Create(bounded, s.actor, uuid.New().String(), svc.Invite{Email: recipient})
	snap := s.trace.snapshot()
	if err != nil || created.ID == "" || outcome != "created" || snap.commit.Sub(snap.insert) != 550*time.Millisecond || end.Sub(snap.commit) != 50*time.Millisecond {
		t.Fatal("lost the commit or response reserve")
	}
	var reset bool
	if s.db.QueryRow(ctx, `SELECT pg_backend_pid()=$1 AND current_setting('lock_timeout')='75ms'
   AND current_setting('statement_timeout')='250ms'`, snap.pid).Scan(&reset) != nil || !reset {
		t.Fatal("write timeouts escaped the transaction or the session was lost")
	}
	short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	deadline, _ := short.Deadline()
	got, err := s.inv.Get(short, s.actor, created.ID)
	if err != nil || got.Email != recipient || deadline.Sub(s.trace.snapshot().read) != 50*time.Millisecond {
		t.Fatal("lost the read response reserve")
	}
	start := time.Now()
	got, err = s.inv.Get(ctx, s.actor, created.ID)
	readAt := s.trace.snapshot().read
	if err != nil || got.ID != created.ID || readAt.Before(start.Add(450*time.Millisecond)) || readAt.After(time.Now().Add(450*time.Millisecond)) {
		t.Fatal("read deadline outside its 450ms budget")
	}
	delta := strings.TrimPrefix(s.logs.String(), beforeLogs)
	assertPoolDiagnostic(t, delta, "commit", "ok", "none", 1, 0)
	assertPoolDiagnostic(t, delta, "read", "ok", "none", 1, 0)
}

func (s *invitationsDBSuite) testPhaseDurations(t *testing.T) {
	const recipient = "guest@example.test"

	t.Run("cancelDuringWritePreservesCanceled", func(t *testing.T) {
		const lockKey = 71001
		s.execAdmin(t, `CREATE FUNCTION app.block_cancel_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				PERFORM pg_advisory_xact_lock(71001);
				RETURN NEW;
			END; $$;
			CREATE TRIGGER block_cancel_write BEFORE INSERT ON app.invitations FOR EACH ROW EXECUTE FUNCTION app.block_cancel_write()`)
		s.cleanupAdmin(t, "DROP TRIGGER IF EXISTS block_cancel_write ON app.invitations; DROP FUNCTION IF EXISTS app.block_cancel_write()")

		lockConn := connectConn(t, s.site.Cluster.AdminDSN("invitations"))
		_, err := lockConn.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lockKey)
		check(t, err)
		unlock := sync.OnceFunc(func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, _ = lockConn.Exec(cleanCtx, "SELECT pg_advisory_unlock($1)", lockKey)
		})
		defer unlock()

		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		cancelCtx, stop := context.WithCancel(t.Context())
		var createErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _, createErr = s.inv.Create(cancelCtx, s.actor, key, svc.Invite{Email: recipient})
		})
		defer func() {
			stop()
			unlock()
			wg.Wait()
		}()

		pgtest.AwaitSQL(t, lockConn, 3*time.Second, 10*time.Millisecond,
			"SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND objid=$1 AND NOT granted)", lockKey)
		stop()
		wg.Wait()
		unlock()

		if !errors.Is(createErr, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", createErr)
		}
		var absent bool
		check(t, s.site.Admin.QueryRow(t.Context(), `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE idempotency_key=$1)`, key).Scan(&absent))
		if !absent {
			t.Fatal("canceled write persisted receipt")
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		findPGPhase(t, events, "write", "canceled")
	})

	t.Run("commitUnknownTakesPrecedenceOverCancel", func(t *testing.T) {
		check(t, s.db.Ping(t.Context()))
		const lockKey = 71002
		s.execAdmin(t, `CREATE FUNCTION app.block_cancel_commit() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				PERFORM pg_advisory_xact_lock(71002);
				RETURN NULL;
			END; $$;
			CREATE CONSTRAINT TRIGGER block_cancel_commit AFTER INSERT ON app.invitations
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.block_cancel_commit()`)
		s.cleanupAdmin(t, "DROP TRIGGER IF EXISTS block_cancel_commit ON app.invitations; DROP FUNCTION IF EXISTS app.block_cancel_commit()")

		lockConn := connectConn(t, s.site.Cluster.AdminDSN("invitations"))
		_, err := lockConn.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lockKey)
		check(t, err)
		unlock := sync.OnceFunc(func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, _ = lockConn.Exec(cleanCtx, "SELECT pg_advisory_unlock($1)", lockKey)
		})
		defer unlock()

		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		cancelCtx, stop := context.WithCancel(t.Context())
		var createErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _, createErr = s.inv.Create(cancelCtx, s.actor, key, svc.Invite{Email: recipient})
		})
		defer func() {
			stop()
			unlock()
			wg.Wait()
		}()

		pgtest.AwaitSQL(t, lockConn, 3*time.Second, 10*time.Millisecond,
			"SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND objid=$1 AND NOT granted)", lockKey)
		stop()
		wg.Wait()
		unlock()

		if !errors.Is(createErr, postgres.ErrCommitUnknown) {
			t.Fatalf("want ErrCommitUnknown, got %v", createErr)
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		findPGPhase(t, events, "write", "ok")
		findPGPhase(t, events, "commit", "outcome_unknown")
	})

	t.Run("cancelDuringRollbackPreservesWriteError", func(t *testing.T) {
		check(t, s.db.Ping(t.Context()))
		s.execAdmin(t, "UPDATE app.team_members SET can_invite=false")
		t.Cleanup(func() {
			s.trace.setOnRollback(nil)
		})
		s.cleanupAdmin(t, "UPDATE app.team_members SET can_invite=true")
		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		cancelCtx, stop := context.WithCancel(t.Context())
		defer stop()
		var canceledInRollback atomic.Bool
		s.trace.setOnRollback(func() {
			canceledInRollback.Store(true)
			stop()
		})
		_, _, err := s.inv.Create(cancelCtx, s.actor, key, svc.Invite{Email: recipient})
		if !canceledInRollback.Load() {
			t.Fatal("rollback hook did not execute")
		}
		if !errors.Is(err, svc.ErrForbidden) {
			t.Fatalf("cancel during rollback overwrote write error: got %v, want ErrForbidden", err)
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		findPGPhase(t, events, "write", "denied")
	})
}

func (s *invitationsDBSuite) testOwnership(t *testing.T) {
	t.Run("lookupPanicReleasesSlot", s.testLookupPanicReleasesSlot)
	t.Run("rollbackPanicReleasesSlot", s.testRollbackPanicReleasesSlot)
	t.Run("singleAcquireHandoffAndContention", s.testSingleAcquireHandoffAndContention)
	t.Run("acquireDiagnosticPanicReleasesSlot", s.testAcquireDiagnosticPanicReleasesSlot)
}

func (s *invitationsDBSuite) testRollbackPanicReleasesSlot(t *testing.T) {
	s.trace.setOnRollback(func() { panic("rollback tracer") })
	defer s.trace.setOnRollback(nil)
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
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			pool, err := pgxpool.NewWithConfig(ctx, s.db.Config())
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
}

func (s *invitationsDBSuite) testLookupPanicReleasesSlot(t *testing.T) {
	ctx := t.Context()
	member := s.seedMember(t)
	tr := &ownershipTracer{}
	cfg := s.site.Cluster.Config("invitations_app")
	cfg.MaxConns = 1
	openCtx, openCancel := context.WithTimeout(ctx, 10*time.Second)
	defer openCancel()
	basePool, err := postgres.NewPool(openCtx, "invitations", cfg)
	check(t, err)
	pCfg := basePool.Config()
	basePool.Close()
	pCfg.ConnConfig.Tracer = tr
	pool, err := pgxpool.NewWithConfig(ctx, pCfg)
	check(t, err)
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
		defer cancel()
		check(t, postgres.ClosePool(closeCtx, pool))
	}()
	check(t, pool.Ping(openCtx))

	invOwn := svc.Invitations{DB: pool}
	key := uuid.New().String()
	_, _, err = invOwn.Create(ctx, member, key, svc.Invite{Email: "panic-release@example.test"})
	check(t, err)

	tr.mu.Lock()
	tr.panicOnLookup = true
	tr.mu.Unlock()
	var caught any
	func() {
		defer func() { caught = recover() }()
		_, _, _ = invOwn.Create(ctx, member, key, svc.Invite{Email: "panic-release@example.test"})
	}()
	if caught == nil {
		t.Fatal("expected tracer-induced panic during lookup")
	}
	if leaked := pool.Stat().AcquiredConns(); leaked != 0 {
		t.Fatalf("lookup panic leaked %d pool connections", leaked)
	}
	follow, out, err := invOwn.Create(ctx, member, uuid.New().String(), svc.Invite{Email: "after-panic@example.test"})
	if err != nil || follow.ID == "" || out != idempotency.OutcomeCreated {
		t.Fatalf("follow-up Create after lookup panic failed: (%+v, %q, %v)", follow, out, err)
	}
}

func (s *invitationsDBSuite) testSingleAcquireHandoffAndContention(t *testing.T) {
	ctx := t.Context()
	member := s.seedMember(t)
	hold, release := context.WithCancel(ctx)
	stealDone := make(chan error, 1)
	var stealStarted atomic.Bool
	var stealWG sync.WaitGroup
	var contended *pgxpool.Pool
	tr := &ownershipTracer{
		onLookupMiss: func() {
			stealStarted.Store(true)
			stealWG.Go(func() {
				c, acqErr := contended.Acquire(ctx)
				if acqErr == nil {
					<-hold.Done()
					c.Release()
				}
				stealDone <- acqErr
			})
		},
	}
	contended = newSingleSlot(t, s.site.Cluster.Config("invitations_app"), tr)
	before := contended.Stat().AcquireCount()
	defer func() {
		release()
		stealWG.Wait()
	}()
	got2, out2, err2 := (svc.Invitations{DB: contended}).Create(ctx, member, uuid.New().String(), svc.Invite{Email: "handoff-contended@example.test"})
	release()
	stealWG.Wait()
	if !stealStarted.Load() {
		t.Fatalf("Create returned before the lookup miss hook ran: %v", err2)
	}
	check(t, <-stealDone)
	acquires := contended.Stat().AcquireCount() - before
	if err2 != nil || got2.ID == "" || out2 != idempotency.OutcomeCreated || acquires != 2 || contended.Stat().AcquiredConns() != 0 {
		t.Fatalf("contended Create failed: (%+v, %q, %v) acquires=%d leaked=%d", got2, out2, err2, acquires, contended.Stat().AcquiredConns())
	}
}

func (s *invitationsDBSuite) testAcquireDiagnosticPanicReleasesSlot(t *testing.T) {
	ctx := t.Context()
	cfg := s.site.Cluster.Config("invitations_app")
	cfg.MaxConns = 1
	pool := openPool(t, "invitations", cfg)
	observer := postgres.Observer{Pool: pool, Message: "invitations postgres"}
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
	if got := pool.Stat().AcquiredConns(); got != 0 {
		t.Fatalf("acquire diagnostic panic leaked %d connections", got)
	}
	if caught != "synthetic_log_panic" {
		t.Fatalf("unexpected panic from acquire diagnostic: %v", caught)
	}
	check(t, pool.Ping(ctx))
}

type panickingLogWriter struct{}

func (panickingLogWriter) Write([]byte) (int, error) {
	panic("synthetic_log_panic")
}

type ownershipTracer struct {
	mu            sync.Mutex
	onLookupMiss  func()
	panicOnLookup bool
	commitHook    func()
	missFired     bool
}

func (tr *ownershipTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(q.SQL, "commit") {
		tr.mu.Lock()
		fn := tr.commitHook
		tr.mu.Unlock()
		if fn != nil {
			fn()
		}
	}
	return ctx
}

func (tr *ownershipTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if q.Err != nil || !q.CommandTag.Select() {
		return
	}
	tr.mu.Lock()
	shouldPanic := tr.panicOnLookup && q.CommandTag.RowsAffected() == 1
	if shouldPanic {
		tr.panicOnLookup = false
	}
	var fn func()
	if !shouldPanic && q.CommandTag.RowsAffected() == 0 && tr.onLookupMiss != nil && !tr.missFired {
		tr.missFired = true
		fn = tr.onLookupMiss
		tr.onLookupMiss = nil
	}
	tr.mu.Unlock()
	if shouldPanic {
		panic("synthetic_tracer_lookup_panic")
	}
	if fn != nil {
		fn()
	}
}
