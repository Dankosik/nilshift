//go:build integration

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const (
	shopRoot       = "../messaging"
	draftBody      = `{"productId":"00000000-0000-4000-8000-000000000001","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}`
	buyer          = "fixture-buyer"
	auditName      = "audit.order_drafted"
	auditDurable   = "AUDIT_ORDER_DRAFTED"
	untrustedTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
)

type lab struct {
	pg           *pgtest.Cluster
	broker       *broker.Server
	bin, catalog string
	peer         *process
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type commandBuild struct {
	once sync.Once
	dir  string
	err  error
}

var (
	commandBuildsMu sync.Mutex
	commandBuilds   = map[string]*commandBuild{}
)

func TestMain(m *testing.M) {
	code := m.Run()
	commandBuildsMu.Lock()
	for _, entry := range commandBuilds {
		if entry.dir != "" {
			_ = os.RemoveAll(entry.dir)
		}
	}
	commandBuildsMu.Unlock()
	os.Exit(code)
}

func compileCommands(packages []string) (string, error) {
	dir, err := os.MkdirTemp("", "e2e-bin-*")
	if err != nil {
		return "", err
	}
	var localPkgs, rootPkgs []string
	for _, pkg := range packages {
		if rel, ok := strings.CutPrefix(pkg, "../../"); ok {
			rootPkgs = append(rootPkgs, "./"+rel)
		} else {
			localPkgs = append(localPkgs, pkg)
		}
	}
	runBuild := func(cmdDir string, pkgs []string) error {
		if len(pkgs) == 0 {
			return nil
		}
		args := append([]string{"build", "-mod=readonly", "-tags=integration", "-o", dir}, pkgs...)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "go", args...)
		cmd.Dir = cmdDir
		cmd.Env = append(os.Environ(), "GOWORK=off")
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("go %v: %w\n%s", args, err, out)
		}
		return nil
	}
	if err := runBuild("", localPkgs); err != nil {
		return dir, err
	}
	if err := runBuild("../..", rootPkgs); err != nil {
		return dir, err
	}
	return dir, nil
}

func buildCommands(t *testing.T, packages ...string) string {
	t.Helper()
	key := strings.Join(packages, "\x00")
	commandBuildsMu.Lock()
	entry, ok := commandBuilds[key]
	if !ok {
		entry = &commandBuild{}
		commandBuilds[key] = entry
	}
	commandBuildsMu.Unlock()

	entry.once.Do(func() {
		entry.dir, entry.err = compileCommands(packages)
	})
	if entry.err != nil {
		t.Fatal(entry.err)
	}
	return entry.dir
}

func newLab(t *testing.T) *lab {
	t.Helper()
	bin := buildCommands(t, shopRoot+"/integration/cmd/catalog",
		shopRoot+"/orders/integration/cmd/orders", shopRoot+"/orders/integration/cmd/orders-worker",
		"../../examples/audit/cmd/subscriber")
	l := &lab{bin: bin}
	l.pg = pgtest.Start(t)
	l.pg.Provision(t, shopRoot+"/orders")
	l.pg.Provision(t, "../../examples/audit")
	return l
}

func (l *lab) startCatalog(t *testing.T) {
	t.Helper()
	l.catalog = freeAddr(t)
	l.peer = l.start(t, "catalog", map[string]string{"CATALOG_ADDR": l.catalog})
	l.peer.listening(t, l.catalog)
}

func (l *lab) resetDB(t *testing.T) {
	t.Helper()
	ordersDB := l.admin(t, "orders")
	execSQL(t, ordersDB, `TRUNCATE app.order_draft, app.draft_request, app.river_job, app.river_leader`)
	auditDB := l.admin(t, "audit")
	execSQL(t, auditDB, `DROP TRIGGER IF EXISTS observe_insert ON app.audit_entry;
		DROP FUNCTION IF EXISTS app.observe_insert();
		DROP SEQUENCE IF EXISTS app.mutations;
		TRUNCATE app.audit_entry, app.inbox, app.inbox_quarantine`)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer listener.Close()
	return listener.Addr().String()
}

type process struct {
	name string
	proc *probe.Process
}

func (l *lab) start(t *testing.T, name string, env map[string]string, args ...string) *process {
	t.Helper()
	procEnv := []string{"HOME=" + t.TempDir()}
	for k, v := range env {
		procEnv = append(procEnv, k+"="+v)
	}
	raw := probe.StartProcess(t, probe.ProcessConfig{
		Dir:       t.TempDir(),
		Env:       procEnv,
		WaitDelay: 15 * time.Second,
	}, filepath.Join(l.bin, name), args...)
	p := &process{name: name, proc: raw}
	t.Cleanup(func() {
		select {
		case <-p.proc.Done():
		default:
			_ = p.proc.Kill()
			_ = p.proc.Wait()
		}
		out := p.proc.Output()
		if strings.Contains(out, probe.Marker) || strings.Contains(out, buyer) {
			t.Errorf("%s output disclosed sensitive data", name)
		}
	})
	return p
}

func (p *process) output(t *testing.T) string {
	t.Helper()
	out := p.proc.Output()
	if strings.Contains(out, probe.Marker) || strings.Contains(out, buyer) {
		t.Fatal("sensitive process output")
	}
	return out
}

func (p *process) running(t *testing.T) {
	t.Helper()
	select {
	case <-p.proc.Done():
		t.Fatalf("%s exited unexpectedly: %v\n%s", p.name, p.proc.Wait(), p.output(t))
	default:
	}
}

func await(t *testing.T, description string, condition func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pending := errors.New("condition is still false")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if condition() {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("timed out waiting for " + description)
	}
}

func (p *process) listening(t *testing.T, addr string) {
	t.Helper()
	await(t, addr, func() bool {
		p.running(t)
		conn, err := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(t.Context(), "tcp4", addr)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	})
}

func (p *process) await(t *testing.T, marker string) {
	t.Helper()
	await(t, marker, func() bool {
		if strings.Contains(p.output(t), marker) {
			return true
		}
		p.running(t)
		return false
	})
}

func (p *process) wait(t *testing.T) error {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 15*time.Second)
	defer cancel()
	err := p.proc.WaitContext(waitCtx)
	if waitCtx.Err() != nil {
		t.Fatalf("%s did not exit within budget", p.name)
	}
	return err
}

func (p *process) kill(t *testing.T) {
	t.Helper()
	check(t, p.proc.Kill())
	err := p.wait(t)
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("expected process death by SIGKILL, got %v", err)
	}
	if status, ok := exitErr.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
		t.Fatal("expected process death by SIGKILL")
	}
}

func (p *process) stop(t *testing.T) {
	t.Helper()
	check(t, p.proc.Signal(syscall.SIGTERM))
	check(t, p.wait(t))
}

func config(t *testing.T, fields map[string]any) string {
	t.Helper()
	path := t.TempDir() + "/config.yaml"
	data, err := json.Marshal(fields)
	check(t, err)
	check(t, os.WriteFile(path, data, 0o600))
	return path
}

func (l *lab) startOrders(t *testing.T, cfg postgres.Config) (string, *process) {
	t.Helper()
	addr := freeAddr(t)
	p := l.start(t, "orders", nil, "-f", l.ordersConfig(t, cfg, addr))
	p.listening(t, addr)
	return addr, p
}

func (l *lab) ordersConfig(t *testing.T, cfg postgres.Config, addr string) string {
	t.Helper()
	return config(t, map[string]any{
		"Postgres": cfg, "Profile": "local", "ListenOn": addr, "TimeoutMillis": 1800,
		"MaxConcurrent": 32, "MaxBytes": 4096,
		"Peers": map[string]any{"Catalog": map[string]any{"Target": l.catalog, "TimeoutMillis": 400}},
	})
}

func (l *lab) startRelay(t *testing.T, env map[string]string) *process {
	t.Helper()
	path := config(t, map[string]any{"Postgres": l.pg.Config("orders_worker"), "JetStream": l.broker.Config(broker.Publisher)})
	return l.start(t, "orders-worker", env, "-f", path)
}

func (l *lab) auditConfig(t *testing.T, cfg postgres.Config, role string) string {
	t.Helper()
	name, durable := auditName, auditDurable
	if role == broker.Secondary {
		name, durable = "second.order_drafted", "SECOND_ORDER_DRAFTED"
	}
	return config(t, map[string]any{"Postgres": cfg, "JetStream": l.broker.Config(role), "LogicalConsumer": name, "Durable": durable, "Generation": "g1"})
}

func (l *lab) admin(t *testing.T, owner string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), l.pg.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

type reply struct {
	status      int
	body        string
	err         error
	traceparent string
}

func (r reply) expect(t *testing.T, status int, contains string) {
	t.Helper()
	if r.err != nil || r.status != status || !strings.Contains(r.body, contains) {
		t.Fatalf("expected HTTP %d containing %q, got %d: %s (%v)", status, contains, r.status, r.body, r.err)
	}
}

func request(ctx context.Context, address, key, body string) reply {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/v1/drafts", strings.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+buyer)
	req.Header.Set("Cookie", "secret="+probe.Marker)
	req.Header.Set("Traceparent", "00-"+untrustedTrace+"-00f067aa0ba902b7-01")
	req.Header.Set("Tracestate", "test="+probe.Marker)
	req.Header.Set("Baggage", "test="+probe.Marker)
	req.Header.Set("Idempotency-Key", strconv.Quote(key))
	res := probe.Send(req, 4096)
	if bytes.Contains(res.Body, []byte(buyer)) {
		return reply{err: errors.New("sensitive Orders response")}
	}
	return reply{res.Status, string(res.Body), res.Err, res.Header.Get("Traceparent")}
}
