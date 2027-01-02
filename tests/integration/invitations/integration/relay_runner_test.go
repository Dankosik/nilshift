//go:build integration

package integration_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/audit/schema"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/events/audit"
	"example.com/backend/tests/integration/invitations/events/contract"
	"example.com/backend/tests/integration/invitations/events/producer"
	relayworker "example.com/backend/tests/integration/invitations/events/worker"
)

func TestInvitationsEventsCore(t *testing.T) {
	cluster := pgtest.Start(t)
	t.Run("resend_requires_local_mail", func(t *testing.T) { testResendRequiresLocalMail(t, cluster) })
	t.Run("mail_source_reader", func(t *testing.T) { testMailSourceReader(t, cluster) })
	t.Run("mail_source_read_only_primary", func(t *testing.T) { testMailSourceReadOnlyPrimary(t, cluster) })
	t.Run("mail_match_read_committed_and_conflict_admission", func(t *testing.T) { testMailMatchReadCommittedAndConflictAdmission(t, cluster) })
	t.Run("relay_runner_lifecycle", func(t *testing.T) { testInvitationRelayRunnerLifecycle(t, cluster) })
}

func testInvitationRelayRunnerLifecycle(t *testing.T, cluster *pgtest.Cluster) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	dropOwner(t, cluster, "invitations")
	dropOwner(t, cluster, "audit")
	provisionDelivery(t, cluster, "../events")

	cluster.Prepare(t, "audit", "worker")
	_, err := migrate.Run(ctx, migrate.Options{
		Owner:  "audit",
		Roles:  []string{"worker"},
		Base:   migrate.Input{FS: schema.MigrationsFS, VerifySQL: schema.VerifySQL},
		Extra:  []migrate.Input{{FS: audit.MigrationsFS}},
		Config: cluster.Config("audit_migrator"),
	}.WithChecks(migrate.Inbox()))
	check(t, err)

	invAdmin := connectConn(t, cluster.AdminDSN("invitations"))
	auditAdmin := connectConn(t, cluster.AdminDSN("audit"))
	writer := openPool(t, "invitations", cluster.Config("invitations_app"))
	recordInv := openProducer(t, writer, producer.Attach)

	brokerSrv := broker.StartInvitations(t)
	baseCfg := relay.Config{
		Postgres:  cluster.Config("invitations_worker"),
		JetStream: brokerSrv.Config(broker.Publisher),
	}

	enqueueInvitation := func(t *testing.T) (invID, eventID string, jobID int64) {
		t.Helper()
		invID = uuid.NewV7().String()
		check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error {
			return recordInv(ctx, tx, invID)
		}))
		jobID, eventID = invitationJob(t, invAdmin, invID)
		return invID, eventID, jobID
	}

	deliverAndStop := func(t *testing.T, cfg relay.Config, jobID int64) {
		t.Helper()
		done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
			return relayworker.Relay().Command("").Run(runCtx, cfg)
		})
		awaitSQLOrDone(t, ctx, invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
			AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE id=$1`, jobID)
		check(t, stopRun())
	}

	t.Run("readiness", func(t *testing.T) {
		cfg := baseCfg
		proxy := probe.StartCountingProxy(t, strings.TrimPrefix(cfg.JetStream.URL, "tls://"))
		cfg.JetStream.URL = "tls://" + proxy.Addr()
		r := relayworker.Relay().Command("")
		prepared := make(chan func(context.Context) bool, 1)
		r.BeforeIntake = func(startup context.Context, ready func(context.Context) bool) error {
			if ready(startup) {
				return errors.New("relay ready before River start")
			}
			prepared <- ready
			return nil
		}
		done, runErr, stop := startBackground(t, ctx, func(runCtx context.Context) error { return r.Run(runCtx, cfg) })
		var ready func(context.Context) bool
		select {
		case ready = <-prepared:
		case <-done:
			t.Fatal(runErr())
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		connected := func() bool { return ready(ctx) }
		awaitCondOrDone(t, ctx, "relay startup", done, runErr, connected)
		for range 3 {
			if !ready(ctx) {
				t.Fatal("idle relay is not ready")
			}
		}
		expect(t, invAdmin, "SELECT NOT EXISTS(TABLE app.river_job)")
		stream, err := connect(t, brokerSrv, broker.Recovery).JS.Stream(ctx, contract.Stream)
		check(t, err)
		if stream.CachedInfo().State.Msgs != 0 {
			t.Fatal("readiness published an invitation")
		}
		_, err = invAdmin.Exec(ctx, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM invitations_worker")
		check(t, err)
		defer func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_, _ = invAdmin.Exec(cleanCtx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_worker")
		}()
		if !ready(ctx) {
			t.Fatal("nonperiodic relay required enqueue access")
		}
		_, err = invAdmin.Exec(ctx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_worker")
		check(t, err)
		_, err = invAdmin.Exec(ctx, "REVOKE SELECT ON app.river_queue FROM invitations_worker")
		check(t, err)
		if ready(ctx) {
			t.Fatal("relay ready without queue access")
		}
		_, err = invAdmin.Exec(ctx, "GRANT SELECT ON app.river_queue TO invitations_worker")
		check(t, err)
		awaitCondOrDone(t, ctx, "queue grant restored", done, runErr, connected)

		brokerSrv.Stop(t)
		awaitCondOrDone(t, ctx, "broker disconnect", done, runErr, func() bool { return !ready(ctx) })
		brokerSrv.Restart(t)
		awaitCondOrDone(t, ctx, "publisher reconnect", done, runErr, connected)
		if active, total := proxy.Stats(); active != 1 || total < 2 {
			t.Fatalf("publisher connections active=%d total=%d, want one live after reconnect", active, total)
		}

		_, eventID, _ := enqueueInvitation(t)
		awaitSQLOrDone(t, ctx, invAdmin, done, runErr, 15*time.Second, 25*time.Millisecond,
			`SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
				FROM app.river_job WHERE queue='publish' AND args->>'event_id'=$1`, eventID)
		check(t, stop())
		if ready(ctx) {
			t.Fatal("relay ready after stop")
		}
		awaitCondOrDone(t, ctx, "publisher closed", nil, nil, func() bool {
			active, _ := proxy.Stats()
			return active == 0
		})
		stream, err = connect(t, brokerSrv, broker.Recovery).JS.Stream(ctx, contract.Stream)
		check(t, err)
		if stream.CachedInfo().State.Msgs != 1 {
			t.Fatal("expected one invitation after reconnect")
		}

		cfg.JetStream = brokerSrv.Config(broker.Recovery)
		done, runErr, stop = startBackground(t, ctx, func(runCtx context.Context) error { return r.Run(runCtx, cfg) })
		select {
		case ready = <-prepared:
		case <-done:
			t.Fatal(runErr())
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		awaitCondOrDone(t, ctx, "relay startup with read-only broker role", done, runErr, connected)
		_, _, deniedJobID := enqueueInvitation(t)
		awaitCondOrDone(t, ctx, "withdrawal after denied publish", done, runErr, func() bool { return !ready(ctx) })
		check(t, stop())
		_, err = invAdmin.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", deniedJobID)
		check(t, err)
	})

	t.Run("revoked_worker_grant_and_audit_delivery", func(t *testing.T) {
		invID, eventID, jobID := enqueueInvitation(t)
		recovery := connect(t, brokerSrv, broker.Recovery)
		stream, err := recovery.JS.Stream(ctx, contract.Stream)
		check(t, err)
		beforeInfo, err := stream.Info(ctx)
		check(t, err)

		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		check(t, err)
		var dialed atomic.Bool
		var acceptWG sync.WaitGroup
		acceptWG.Go(func() {
			if c, err := ln.Accept(); err == nil {
				dialed.Store(true)
				_ = c.Close()
			}
		})
		defer func() {
			_ = ln.Close()
			acceptWG.Wait()
		}()

		_, err = invAdmin.Exec(ctx, "REVOKE SELECT ON app.river_queue FROM invitations_worker")
		check(t, err)
		defer func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_, _ = invAdmin.Exec(cleanCtx, "GRANT SELECT ON app.river_queue TO invitations_worker")
		}()
		deniedCfg := baseCfg
		deniedCfg.JetStream.URL = "tls://" + ln.Addr().String()
		if runErr := relayworker.Relay().Command("").Run(ctx, deniedCfg); !errors.Is(runErr, jobs.ErrAccess) {
			t.Fatalf("Run with revoked river_queue grant = %v, want jobs.ErrAccess", runErr)
		}
		if dialed.Load() {
			t.Fatal("revoked relay dialed JetStream")
		}
		_, err = invAdmin.Exec(ctx, "GRANT SELECT ON app.river_queue TO invitations_worker")
		check(t, err)

		_, err = invAdmin.Exec(ctx, "REVOKE UPDATE (kind, max_attempts) ON app.river_job FROM invitations_worker")
		check(t, err)
		defer func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_, err := invAdmin.Exec(cleanCtx, "GRANT UPDATE (kind, max_attempts) ON app.river_job TO invitations_worker")
			check(t, err)
		}()
		deliverAndStop(t, baseCfg, jobID)
		info, err := stream.Info(ctx)
		check(t, err)
		if info.State.Msgs != beforeInfo.State.Msgs+1 {
			t.Fatalf("after delivering invitation got %d messages, want %d", info.State.Msgs, beforeInfo.State.Msgs+1)
		}

		auditSub := runner.Subscriber[runner.Config]{
			Owner:       "audit",
			ServiceName: "audit",
			Stream:      contract.Stream,
			Subject:     string(contract.Created),
			CheckAccess: func(checkCtx context.Context, pool *pgxpool.Pool) error {
				_, err := pool.Exec(checkCtx, "SELECT event_id, invitation_id FROM app.invitation_created LIMIT 0")
				return err
			},
			Apply: runner.Fixed[runner.Config](audit.Handler()),
		}
		subDone, subErrFn, stopSub := startBackground(t, ctx, func(subCtx context.Context) error {
			return auditSub.Run(subCtx, runner.Config{
				Postgres:        cluster.Config("audit_worker"),
				JetStream:       brokerSrv.Config(broker.Subscriber),
				LogicalConsumer: "audit",
				Durable:         "AUDIT_INVITATION_CREATED",
				Generation:      "g1",
			})
		})
		awaitSQLOrDone(t, ctx, auditAdmin, subDone, subErrFn, 15*time.Second, 25*time.Millisecond, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND (SELECT count(*)=1 FROM app.invitation_created WHERE event_id=$1 AND invitation_id=$2)`, eventID, invID)
		check(t, stopSub())
	})

	t.Run("real_binary_telemetry_and_flag_redaction", func(t *testing.T) {
		bin := buildBinary(t, "invitations-relay", "../events/cmd/worker")

		var sawTraces, sawMetrics, sawRiverSpan, sawPublishSpan, sawPoolMetric, sawAttemptMetric atomic.Bool
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			var reader io.Reader = req.Body
			if req.Header.Get("Content-Encoding") == "gzip" {
				gz, gzErr := gzip.NewReader(req.Body)
				if gzErr != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				defer gz.Close()
				reader = gz
			}
			body, readErr := io.ReadAll(reader)
			if readErr != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if bytes.Contains(body, []byte("invitations-relay")) {
				switch req.URL.Path {
				case "/v1/traces":
					sawTraces.Store(true)
					if bytes.Contains(body, []byte("river.attempt")) {
						sawRiverSpan.Store(true)
					}
					if bytes.Contains(body, []byte("outbox.publish")) {
						sawPublishSpan.Store(true)
					}
				case "/v1/metrics":
					sawMetrics.Store(true)
					if bytes.Contains(body, []byte("db_pool_connections")) {
						sawPoolMetric.Store(true)
					}
					if bytes.Contains(body, []byte("jobs_attempts_total")) {
						sawAttemptMetric.Store(true)
					}
				}
			}
			w.WriteHeader(http.StatusOK)
		}))
		srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
		srv.StartTLS()

		caPath := filepath.Join(t.TempDir(), "otel-ca.pem")
		check(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))

		_, _, jobID := enqueueInvitation(t)
		cfgPath := writeJSONFile(t, t.TempDir(), "worker.yaml", map[string]any{
			"Postgres":  cluster.Config("invitations_worker"),
			"JetStream": brokerSrv.Config(broker.Publisher),
			"Telemetry": map[string]any{
				"Enabled":              true,
				"Endpoint":             strings.TrimPrefix(srv.URL, "https://"),
				"CAFile":               caPath,
				"SampleRatio":          1,
				"ExportIntervalMillis": 100,
			},
		})

		proc := probe.StartProcess(t, probe.ProcessConfig{Env: []string{}, WaitDelay: 8 * time.Second}, bin, "-f", cfgPath)
		awaitSQLOrDone(t, ctx, invAdmin, proc.Done(), proc.Wait, 15*time.Second, 25*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, jobID)
		awaitCondOrDone(t, ctx, "pool metric exported before stop", proc.Done(), proc.Wait, sawPoolMetric.Load)
		if err := proc.Stop(); err != nil {
			t.Fatalf("invitations relay clean stop failed: %v stderr=%q", err, proc.Stderr())
		}
		if proc.Stderr() != "" {
			t.Fatalf("unexpected stderr on clean stop: %q", proc.Stderr())
		}
		if !sawTraces.Load() || !sawMetrics.Load() || !sawRiverSpan.Load() || !sawPublishSpan.Load() ||
			!sawPoolMetric.Load() || !sawAttemptMetric.Load() {
			t.Fatalf("missing telemetry export: traces=%t metrics=%t river=%t publish=%t pool=%t attempts=%t",
				sawTraces.Load(), sawMetrics.Load(), sawRiverSpan.Load(), sawPublishSpan.Load(),
				sawPoolMetric.Load(), sawAttemptMetric.Load())
		}

		const flagCanary = "SECRET_INV_FLAG_CANARY"
		badFlagCmd := exec.CommandContext(ctx, bin, "--"+flagCanary+"=1")
		badFlagCmd.Env = []string{}
		badOut, badErr := badFlagCmd.CombinedOutput()
		if badErr == nil || string(badOut) != "invitations relay failed configuration_invalid component=config reason=invalid_flags\n" || strings.Contains(string(badOut), flagCanary) {
			t.Fatalf("unknown flag got err=%v out=%q", badErr, badOut)
		}
	})
}
