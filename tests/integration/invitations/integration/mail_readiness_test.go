//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/probe"
)

type heldSend struct {
	started chan struct{}
	release chan struct{}
	failure error
}

func (s heldSend) Send(ctx context.Context, m mail.Message) (mail.Receipt, error) {
	select {
	case s.started <- struct{}{}:
	case <-ctx.Done():
		return mail.Receipt{}, ctx.Err()
	}
	select {
	case <-s.release:
		if s.failure != nil {
			return mail.Receipt{}, s.failure
		}
		return mail.Receipt{Provider: "stub", MessageID: m.DeliveryID}, nil
	case <-ctx.Done():
		return mail.Receipt{}, ctx.Err()
	}
}

func (s *dispatchSuite) testDiagnosticsLostDuringDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	life, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	pool := openWorkerPool(t, "invitations", s.cluster.Config("invitations_worker"))
	addr := freeAddress(t)
	cfg := service.LocalConfig{Profile: "local", ListenOn: addr, MaxConcurrent: 4, TimeoutMillis: 500, MaxBytes: 4096}
	active := s.createInvitation(t, uuid.New().String(), "drain@example.test")
	sender := heldSend{started: make(chan struct{}, 1), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(sender.release) })
	defer release()
	var listener net.Listener
	var serveDone <-chan error
	var ready func(context.Context) bool
	var stopping atomic.Bool
	waiting := make(chan struct{}, 2)
	local := s.mailWorker
	local.BeforeIntake = func(startup context.Context, checkReady func(context.Context) bool) error {
		ready = checkReady
		server, err := web.New(cfg.Server(), http.NotFoundHandler(), web.WithReady(ready))
		if err != nil {
			return err
		}
		listener, serveDone, err = server.Start(life, startup, fail)
		return err
	}
	local.CheckAccess = func(probeCtx context.Context, p *pgxpool.Pool) error {
		if !stopping.Load() {
			return s.mailWorker.CheckAccess(probeCtx, p)
		}
		waiting <- struct{}{}
		<-probeCtx.Done()
		return nil
	}
	runDone := make(chan error, 1)
	go func() { runDone <- local.Run(life, pool, sender, 1, 5*time.Second) }()
	select {
	case <-sender.started:
	case err := <-runDone:
		t.Fatalf("premature worker exit: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	awaitCondOrDone(t, ctx, "active worker", life.Done(), life.Err, func() bool { return ready(ctx) })
	stopping.Store(true)
	results := make(chan bool, 2)
	for range 2 {
		go func() { results <- ready(ctx) }()
		select {
		case <-waiting:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	check(t, listener.Close())
	<-life.Done()
	if !errors.Is(context.Cause(life), web.ErrServe) {
		t.Fatalf("lost listener cause: %v", context.Cause(life))
	}
	for range 2 {
		select {
		case late := <-results:
			if late {
				t.Fatal("late successful probe")
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr); err == nil {
		conn.Close()
		t.Fatal("lost listener still accepts connections")
	}
	queued := s.createInvitation(t, uuid.New().String(), "later@example.test")
	select {
	case err := <-runDone:
		t.Fatalf("worker abandoned active send: %v", err)
	default:
	}
	release()
	select {
	case err := <-runDone:
		check(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-serveDone; !errors.Is(err, web.ErrServe) || strings.Contains(err.Error(), addr) {
		t.Fatalf("diagnostic exit: %v", err)
	}
	s.assertSQL(t, `SELECT d.status='sent' AND j.state='completed' FROM app.mail_deliveries d
		JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, active)
	s.assertSQL(t, "SELECT state='available' AND attempt=0 FROM app.river_job WHERE args->>'delivery_id'=$1", queued)
	s.exec(t, "DELETE FROM app.river_job WHERE args->>'delivery_id'=$1", queued)
	pool.Close()
	if ready(ctx) || len(waiting) > 0 {
		t.Fatal("probe touched stopped resources")
	}
	rebound, err := net.Listen("tcp4", addr)
	check(t, err)
	check(t, rebound.Close())
}

func TestLocalMailReadiness(t *testing.T) {
	site := newMailSite(t)
	api := site.serveMail(t)
	provider := startResendStub(t)
	dir := t.TempDir()
	bin := buildBinary(t, dir, "local-mail", "../jobs/cmd/worker")
	admin := connectConn(t, site.Cluster.AdminDSN("invitations"))
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cfg := resendworker.Config{
		Postgres:   site.Cluster.Config("invitations_worker"),
		Mail:       provider.config("Invitations <no-reply@example.test>"),
		MaxWorkers: 1,
	}
	start := func(file string) *probe.Process {
		t.Helper()
		return probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 12 * time.Second}, bin, "-f", file)
	}
	createMail := func(body string) string {
		t.Helper()
		req := site.signed(t, post(t, api, body), "admin")
		req.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
		id := create(t, api, req)
		var delivery string
		check(t, admin.QueryRow(ctx, "SELECT delivery_id FROM app.mail_deliveries WHERE source_id=$1", id).Scan(&delivery))
		return delivery
	}
	waitSent := func(p *probe.Process, id string, calls int) {
		t.Helper()
		awaitSQLOrDone(t, ctx, admin, p.Done(), p.Wait, 15*time.Second, 25*time.Millisecond,
			`SELECT EXISTS (SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
			WHERE d.delivery_id=$1 AND j.args->>'delivery_id'=d.delivery_id::text AND d.status='sent' AND j.state='completed')`, id)
		msg, ok := provider.byKey(id)
		if !ok || provider.callsFor(id) != calls {
			t.Fatalf("delivery %s accepted=%v calls=%d, want %d", id, ok, provider.callsFor(id), calls)
		}
		expect(t, admin, "SELECT provider_message_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1", id, msg.ID)
	}
	plain := start(writeJSONFile(t, dir, "plain.yaml", cfg))
	waitSent(plain, createMail(payload), 1)
	check(t, plain.Stop())
	if strings.Contains(plain.Output(), `"http"`) {
		t.Fatal("worker without diagnostics started HTTP")
	}

	busy, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer busy.Close()
	addr := busy.Addr().String()
	file := writeJSONFile(t, dir, "diagnostics.yaml", struct {
		resendworker.Config
		Diagnostics service.LocalConfig
	}{cfg, service.LocalConfig{Profile: "local", ListenOn: addr, MaxConcurrent: 4, TimeoutMillis: 500, MaxBytes: 4096}})
	pending := createMail(changed)
	blocked := start(file)
	if err := blocked.WaitContext(ctx); err == nil || !strings.Contains(blocked.Output(), "listen_failed") || strings.Contains(blocked.Output(), addr) {
		t.Fatalf("occupied address: %v, output=%s", err, blocked.Output())
	}
	expect(t, admin, "SELECT state='available' AND attempt=0 FROM app.river_job WHERE args->>'delivery_id'=$1", pending)
	if provider.callsFor(pending) != 0 {
		t.Fatal("occupied port allowed dispatch")
	}
	check(t, busy.Close())
	p := start(file)
	url := "http://" + addr
	probes := func(status int) {
		t.Helper()
		awaitCondOrDone(t, ctx, "worker readiness", p.Done(), p.Wait, func() bool {
			r := probe.Get(ctx, url+"/readyz", 4096)
			return r.Err == nil && r.Status == status
		})
		if r := probe.Get(ctx, url+"/livez", 4096); r.Err != nil || r.Status != http.StatusOK {
			t.Fatalf("worker liveness: %+v", r)
		}
		send(t, api, request(t, api, http.MethodGet, "/readyz", ""), http.StatusOK, "")
		t.Logf("worker PID %d readiness %d, liveness and API readiness 200", p.PID(), status)
	}
	probes(200)
	waitSent(p, pending, 1)
	site.exec(t, "ALTER VIEW app.invitation_mail_source RENAME COLUMN access_revoked TO revoked")
	probes(503)
	site.exec(t, "ALTER VIEW app.invitation_mail_source RENAME COLUMN revoked TO access_revoked")
	probes(200)
	site.exec(t, "REVOKE SELECT ON app.invitation_mail_source FROM invitations_worker")
	probes(503)
	site.exec(t, "GRANT SELECT ON app.invitation_mail_source TO invitations_worker")
	probes(200)
	site.exec(t, "REVOKE UPDATE (provider_message_id) ON app.mail_deliveries FROM invitations_worker")
	probes(503)
	delivery := createMail(`{"email":"accepted@example.test"}`)
	var job int64
	check(t, admin.QueryRow(ctx, "SELECT id FROM app.river_job WHERE args->>'delivery_id'=$1", delivery).Scan(&job))
	awaitSQLOrDone(t, ctx, admin, p.Done(), p.Wait, 15*time.Second, 15*time.Millisecond,
		`SELECT state IN ('available', 'retryable') AND attempt=1 AND cardinality(errors)=1
		FROM app.river_job WHERE id=$1`, job)
	accepted, ok := provider.byKey(delivery)
	if !ok || provider.callsFor(delivery) != 1 {
		t.Fatal("provider did not accept the first attempt")
	}
	expect(t, admin, `SELECT status='pending' AND provider_message_id IS NULL AND attempt_count=0
		AND river_job_id IS NULL AND finalized_at IS NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delivery)
	site.exec(t, "GRANT UPDATE (provider_message_id) ON app.mail_deliveries TO invitations_worker")
	probes(200)
	waitSent(p, delivery, 2)
	expect(t, admin, `SELECT d.provider_message_id=$2 AND d.river_job_id=$3 AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, delivery, accepted.ID, job)
	waitSent(p, createMail(`{"email":"recovered@example.test"}`), 1)
	site.count(t, 4)
	check(t, p.Stop())
	rebound, err := net.Listen("tcp4", addr)
	check(t, err)
	check(t, rebound.Close())
}
