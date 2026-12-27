//go:build integration

package integration_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	health "google.golang.org/grpc/health/grpc_health_v1"

	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/probe"
)

func TestMailSourceReadOnlyPrimary(t *testing.T) {
	dir := t.TempDir()
	bin := buildBinary(t, dir, "mail-source", "../events/cmd/mail-source")
	db := startDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Admin.Exec(ctx, sql, args...)
		check(t, err)
	}
	id := uuid.New().String()
	const email = "invitee@example.test"
	exec("INSERT INTO app.invitations (id, team_id, created_by, email) VALUES ($1, gen_random_uuid(), gen_random_uuid(), $2)", id, email)
	exec("ALTER ROLE invitations_app IN DATABASE invitations SET default_transaction_read_only = on")
	if err := db.App.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("cold writer got %T, want ErrTarget", err)
	}

	check(t, mtls.Write(dir, "mail-worker.test"))
	tls := func(name string) peer.TLS {
		return peer.TLS{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, name+".pem"), KeyFile: filepath.Join(dir, name+".key")}
	}
	addr := freeAddress(t)
	cfg := db.Cluster.Config("invitations_app")
	cfg.MaxConns = 1
	file := writeJSONFile(t, dir, "source.yaml", mailserver.Config{
		Postgres: cfg,
		RPC: mailserver.ServerConfig{
			Server:       service.Server{ListenOn: addr, TimeoutMillis: 2000, MaxBytes: 64 << 10, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
			TLS:          tls("server"),
			AllowedPeers: []string{"mail-worker.test"},
		},
	})
	exec("REVOKE SELECT (email) ON app.invitations FROM invitations_app")
	denied := probe.StartProcess(t, probe.ProcessConfig{}, bin, "-f", file)
	if err := denied.WaitContext(ctx); err == nil || !strings.Contains(denied.Output(), "42501") {
		t.Fatal("mail source startup must fail with a privilege diagnostic")
	}
	for _, private := range []string{probe.Marker, cfg.Address, cfg.PasswordFile, cfg.CAFile, cfg.User} {
		if strings.Contains(denied.Output(), private) {
			t.Fatal("mail source disclosed connection details on startup failure")
		}
	}
	exec("GRANT SELECT (email) ON app.invitations TO invitations_app")
	server := probe.StartProcess(t, probe.ProcessConfig{}, bin, "-f", file)
	conn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10, rpcclient.Target{Target: addr, TimeoutMillis: 1500}, tls("mail-worker.test"), "server.test")
	check(t, err)
	defer conn.Close()
	awaitServing := func() {
		t.Helper()
		awaitCondOrDone(t, ctx, "mail source serving", server.Done(), server.Wait, func() bool {
			return rpcclient.Ready(ctx, conn)
		})
	}
	awaitServing()
	client := invmailv1.NewInvitationsMailServiceClient(conn)
	req := &invmailv1.GetInvitationMailDataRequest{InvitationId: &id}
	active, err := client.GetInvitationMailData(ctx, req)
	check(t, err)
	if active.GetInvitationId() != id || active.GetStatus() != invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE || active.GetRecipientEmail() != email {
		t.Fatal("expected an active invitation with the recipient")
	}

	backend := func() int32 {
		t.Helper()
		var pid int32
		check(t, db.Admin.QueryRow(ctx, "SELECT (SELECT pid FROM pg_stat_activity WHERE usename='invitations_app')").Scan(&pid))
		return pid
	}
	first := backend()
	exec("UPDATE app.invitations SET access_revoked = true WHERE id=$1", id)
	exec("SELECT pg_terminate_backend($1, 5000)", first)
	awaitServing()
	if backend() == first {
		t.Fatal("mail source did not reconnect")
	}
	for _, change := range []struct{ breakSQL, repairSQL string }{
		{"REVOKE SELECT (access_revoked) ON app.invitations FROM invitations_app", "GRANT SELECT (access_revoked) ON app.invitations TO invitations_app"},
		{"ALTER TABLE app.invitations ALTER COLUMN email TYPE varchar", "ALTER TABLE app.invitations ALTER COLUMN email TYPE text"},
		{"ALTER TABLE app.invitations ALTER COLUMN access_revoked DROP NOT NULL", "ALTER TABLE app.invitations ALTER COLUMN access_revoked SET NOT NULL"},
		{
			`ALTER TABLE app.invitations ALTER COLUMN email DROP NOT NULL;
			UPDATE app.invitations SET email=NULL;
			ALTER TABLE app.invitations ADD CONSTRAINT required_email NOT NULL email NOT VALID`,
			`UPDATE app.invitations SET email='invitee@example.test';
			ALTER TABLE app.invitations VALIDATE CONSTRAINT required_email`,
		},
	} {
		exec(change.breakSQL)
		for probeNumber := range 2 {
			reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{})
			check(t, err)
			if reply.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
				t.Fatalf("mail source serving on probe %d after %s", probeNumber+1, change.breakSQL)
			}
		}
		exec(change.repairSQL)
		awaitServing()
	}
	revoked, err := client.GetInvitationMailData(ctx, req)
	check(t, err)
	if revoked.GetInvitationId() != id || revoked.GetStatus() != invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED || revoked.RecipientEmail != nil {
		t.Fatal("expected a revoked invitation without a recipient")
	}
	check(t, server.Stop())
}
