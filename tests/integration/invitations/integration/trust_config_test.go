//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/internal/app"
)

func TestInvitationTrustConfigAndLifecycle(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "invitations", "app,worker")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	admin := connectConn(t, cluster.AdminDSN("invitations"))
	_, err := admin.Exec(ctx, "REVOKE CONNECT ON DATABASE invitations FROM invitations_app, invitations_worker")
	check(t, err)
	if out, err := cluster.Migration(t, "../jobs", "invitations").CombinedOutput(); err != nil {
		t.Fatalf("migrate Invitations Jobs: %v\n%s", err, out)
	}
	_, err = admin.Exec(ctx, "GRANT CONNECT ON DATABASE invitations TO invitations_app, invitations_worker")
	check(t, err)

	dir := t.TempDir()
	check(t, mtls.Write(dir, "other"))
	wrongDir := t.TempDir()
	check(t, mtls.Write(wrongDir))

	serverCert, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	check(t, err)
	provider := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	issuerSrv := httptest.NewTestServer(t, provider)
	issuerSrv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS13}
	issuerSrv.StartTLS()
	issuerURL := issuerSrv.URL + "/realms/test"

	const (
		teamID    = "10000000-0000-4000-8000-000000000001"
		accountID = "20000000-0000-4000-8000-000000000001"
	)

	apiBin := buildBinary(t, t.TempDir(), "invitations-api", "../jobs/cmd/api")
	apiAddr := freeAddress(t)

	validAPICfg := app.Config{
		ListenOn:           apiAddr,
		TimeoutMillis:      2000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      8,
		TLS: web.TLS{
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		TeamID:   teamID,
		Postgres: cluster.Config("invitations_app"),
	}
	validAPICfg.Identity.Issuer = issuerURL
	validAPICfg.Identity.CAFile = filepath.Join(dir, "ca.pem")
	validAPICfg.Identity.ClientID = "team-web"
	validAPICfg.Identity.Audience = "team-api"

	assertNoSecretLeak := func(tb *testing.T, text string, extra ...string) {
		tb.Helper()
		for _, s := range append([]string{dir, wrongDir, "PRIVATE KEY", "@example.test"}, extra...) {
			if s != "" && strings.Contains(text, s) {
				tb.Fatalf("diagnostic output leaked sensitive value %q:\n%s", s, text)
			}
		}
	}

	t.Run("startupTrustRefusal", func(t *testing.T) {
		cfg := validAPICfg
		cfg.Identity.CAFile = filepath.Join(wrongDir, "ca.pem")
		cfgPath := writeJSONFile(t, t.TempDir(), "invitations.yaml", cfg)
		runCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		out, err := exec.CommandContext(runCtx, apiBin, "-f", cfgPath).CombinedOutput()
		logs := string(out)
		assertNoSecretLeak(t, logs)
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok || exit.ExitCode() != 1 || !strings.Contains(logs, "invitations phase=startup outcome=failed cause=trust_unavailable\n") {
			t.Fatalf("wrong issuer CA: err=%v logs=%q, want exit 1 with trust_unavailable", err, logs)
		}
	})

	apiCfgPath := writeJSONFile(t, t.TempDir(), "invitations.yaml", struct {
		app.Config
		ResendDisabled bool
	}{Config: validAPICfg, ResendDisabled: true})
	execSQL := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		check(t, err)
	}
	verifyMigration := func(want string) {
		t.Helper()
		out, err := cluster.Migration(t, "../jobs", "invitations").CombinedOutput()
		if (err == nil) != (want == "applied=0") || strings.TrimSpace(string(out)) != want {
			t.Fatalf("jobs migration got %q, %v, want %s", out, err, want)
		}
	}
	execSQL("ALTER VIEW app.invitation_resend_source RENAME COLUMN created_by TO incompatible")
	refuseStartup(t, apiBin, validAPICfg, "postgres_target", nil)
	verifyMigration(`migration_postconditions check=Extra[0].VerifySQL cause="expected true"`)
	execSQL("ALTER VIEW app.invitation_resend_source RENAME COLUMN incompatible TO created_by")
	execSQL(`ALTER TABLE app.invitation_resends ALTER COLUMN requested_at DROP NOT NULL;
		ALTER TABLE app.invitation_resends ADD CONSTRAINT resend_time NOT NULL requested_at NOT VALID`)
	refuseStartup(t, apiBin, validAPICfg, "postgres_target", nil)
	verifyMigration(`migration_postconditions check=Extra[0].VerifySQL cause="expected true"`)
	execSQL("ALTER TABLE app.invitation_resends VALIDATE CONSTRAINT resend_time")
	verifyMigration("applied=0")

	deliveryGrants := []string{"UPDATE (requested_at) ON app.invitation_resends", "INSERT (args) ON app.river_job"}
	for _, permission := range deliveryGrants {
		execSQL("REVOKE " + permission + " FROM invitations_app")
		refuseStartupFile(t, apiBin, validAPICfg, apiCfgPath, "postgres_target", nil)
		execSQL("GRANT " + permission + " TO invitations_app")
	}

	apiProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 8 * time.Second}, apiBin, "-f", apiCfgPath)

	roots, err := tlsroots.LoadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		},
	}
	defer client.CloseIdleConnections()

	apiBase := "https://" + apiAddr
	readyCtx, stopReady := context.WithTimeout(ctx, 10*time.Second)
	_, err = backoff.Retry(readyCtx, func() (struct{}, error) {
		select {
		case <-apiProc.Done():
			return struct{}{}, backoff.Permanent(fmt.Errorf("API exited early: %w", apiProc.Wait()))
		default:
		}
		req, err := http.NewRequestWithContext(readyCtx, http.MethodGet, apiBase+"/readyz", http.NoBody)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			return struct{}{}, err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return struct{}{}, errors.New("not ready")
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	stopReady()
	if err != nil {
		t.Fatalf("API never became ready: %v\n%s", err, apiProc.Output())
	}

	verifyStatus := func(method, path string, want int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, apiBase+path, http.NoBody)
		check(t, err)
		got := probe.SendWith(client, req, 4096)
		if got.Err != nil || got.Status != want {
			t.Fatalf("%s %s: got %d %v, want %d", method, path, got.Status, got.Err, want)
		}
		if want == http.StatusUnauthorized && (got.Header.Get("WWW-Authenticate") != "Bearer" || got.Header.Get("Cache-Control") != "no-store") {
			t.Fatal("routing failure bypassed protected response headers")
		}
	}
	verifyStatus(http.MethodGet, "/unknown", http.StatusUnauthorized)
	verifyStatus(http.MethodDelete, "/v1/invitations", http.StatusUnauthorized)
	execSQL("ALTER TABLE app.invitation_resends DROP CONSTRAINT invitation_resends_pkey")
	verifyStatus(http.MethodGet, "/readyz", http.StatusOK)
	refuseStartup(t, apiBin, validAPICfg, "postgres_target", nil)
	verifyMigration(`migration_postconditions check=Extra[0].VerifySQL cause="expected true"`)
	execSQL("ALTER TABLE app.invitation_resends ADD PRIMARY KEY (invitation_id)")
	execSQL(`REVOKE SELECT, INSERT ON app.invitation_resends FROM invitations_app;
		GRANT SELECT (invitation_id, requested_at), INSERT (invitation_id) ON app.invitation_resends TO invitations_app;
		REVOKE SELECT ON app.invitation_resend_source FROM invitations_app;
		GRANT SELECT (id, team_id, created_by, access_revoked) ON app.invitation_resend_source TO invitations_app`)
	verifyStatus(http.MethodGet, "/readyz", http.StatusOK)
	deliveryGrants = append(deliveryGrants, "SELECT (created_by) ON app.invitation_resend_source",
		"SELECT (requested_at) ON app.invitation_resends", "SELECT (invitation_id) ON app.invitation_resends", "INSERT (invitation_id) ON app.invitation_resends")
	for _, permission := range append(deliveryGrants, "INSERT (email) ON app.invitations", "INSERT ON app.request_receipt", "INSERT (delivery_id) ON app.mail_deliveries") {
		execSQL("REVOKE " + permission + " FROM invitations_app")
		verifyStatus(http.MethodGet, "/readyz", http.StatusServiceUnavailable)
		verifyStatus(http.MethodGet, "/livez", http.StatusOK)
		execSQL("GRANT " + permission + " TO invitations_app")
		verifyStatus(http.MethodGet, "/readyz", http.StatusOK)
	}

	_, err = admin.Exec(ctx, `WITH linked AS (
		INSERT INTO app.invitation_accounts (issuer, subject, account_id) VALUES ($1, 'employee', $2)
		RETURNING account_id
	) INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
		SELECT $3, account_id, true, true, true FROM linked`, issuerURL, accountID, teamID)
	check(t, err)

	validTok := provider.SignAccess(t, map[string]any{"iss": issuerURL})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBase+"/v1/invitations", strings.NewReader(`{"email":"alice@example.test"}`))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	req.Header.Set("Authorization", "Bearer "+validTok)
	resp, err := client.Do(req)
	check(t, err)
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	check(t, err)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("authorized create: got %d (%s), want 201", resp.StatusCode, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(body, &created))
	var deliveryID string
	check(t, admin.QueryRow(ctx, `SELECT d.delivery_id::text FROM app.mail_deliveries d
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.source_id=$1 AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail'`, created.ID).Scan(&deliveryID))
	if deliveryID == "" {
		t.Fatal("missing enqueued mail delivery")
	}
	resend, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBase+"/v1/invitations/"+created.ID+"/resends", http.NoBody)
	check(t, err)
	resend.Header.Set("Authorization", "Bearer "+validTok)
	resend.Header.Set("Idempotency-Key", req.Header.Get("Idempotency-Key"))
	resp, err = client.Do(resend)
	check(t, err)
	checkResponse(t, resp, http.StatusForbidden, "forbidden").hides(t, created.ID)
	expect(t, admin, `SELECT (SELECT count(*) FROM app.request_receipt)=1
		AND (SELECT count(*) FROM app.mail_deliveries)=1 AND (SELECT count(*) FROM app.river_job)=1
		AND NOT EXISTS (SELECT FROM app.invitation_resends)`)

	if err := apiProc.Stop(); err != nil {
		t.Fatalf("invitations API did not stop cleanly: %v\n%s", err, apiProc.Output())
	}
	assertNoSecretLeak(t, apiProc.Output(), validTok)
}
