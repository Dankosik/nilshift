//go:build integration

package adoption_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const (
	museumID   = "303f581f-7afb-402a-a880-6cdca54f5512"
	exhibitID  = "64e7e9ef-6d3b-4946-965e-112bb6be3d01"
	editorID   = "61b81a67-fefb-4be6-b643-9387060ec866"
	reviewPath = "/v1/exhibitions/" + exhibitID + "/titles/en"
	renamePath = reviewPath + "/rename"
	cardPath   = "/v1/public/" + museumID + "/exhibitions/" + exhibitID + "/en"
)

type museumLab struct {
	dir, bin, token, first, second string
	auth                           identity.BearerConfig
	unscoped                       string
	client                         *http.Client
	db                             *pgtest.Cluster
	admin                          *pgx.Conn
	gate                           *postgrestest.Gate
}

func prepareMuseum(t *testing.T, dir, bin string) *museumLab {
	t.Helper()
	db := pgtest.StartFrom(t, dir)
	database := db.Provision(t, dir)
	if database.App.User != "museum_app" || database.Worker.User != "museum_worker" || database.Webhook.User != "" {
		t.Fatal("unexpected museum roles")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(probe.IssueTLS(t, bin, "api")) {
		t.Fatal("missing API roots")
	}
	client := &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}}
	t.Cleanup(client.CloseIdleConnections)
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "web", Audience: "api"}
	m := &museumLab{
		dir: dir, bin: bin, db: db, admin: adoptionAdmin(t, db, "museum"), client: client,
		auth:     identity.BearerConfig{TrustSource: issuer.TrustSource(t), Profile: profile},
		token:    issuer.AccessToken(t, profile, "user", "titles:edit"),
		unscoped: issuer.AccessToken(t, profile, "user", "other"),
	}
	m.exec(t, "INSERT INTO app.editors VALUES ($1,$2,'user',$3)", museumID, issuer.URL, editorID)
	m.exec(t, "INSERT INTO app.exhibitions VALUES ($1,$2,true)", exhibitID, museumID)
	m.exec(t, "INSERT INTO app.titles VALUES ($1,$2,'en',1,'Gallery'),($1,$2,'fr',1,'Galerie')", museumID, exhibitID)
	m.exec(t, "INSERT INTO app.contacts VALUES ($1,'curator@museum.test')", exhibitID)
	return m
}

func (m *museumLab) editorConfig(t *testing.T, pg postgres.Config) map[string]any {
	t.Helper()
	cfg := m.config(t, pg)
	cfg["Identity"] = m.auth
	return cfg
}

func (m *museumLab) startEditors(t *testing.T) {
	t.Helper()
	cfg := m.editorConfig(t, m.db.Config("museum_app"))
	m.checkBudget(t, cfg)
	m.first = m.serve(t, "editor", cfg)
	m.gate = m.db.Gate(t, "museum_app")
	m.second = m.serve(t, "editor", m.editorConfig(t, m.gate.Config))
	m.expect(t, m.send(t.Context(), m.first+reviewPath, "", "", ""), 401, "unauthorized")
	m.expect(t, m.send(t.Context(), m.first+renamePath, m.unscoped, "", "invalid"), 403, "forbidden")
}

func (m *museumLab) config(t *testing.T, pg postgres.Config) map[string]any {
	pg.MaxConns = 4
	return map[string]any{
		"Postgres": pg, "ListenOn": freeLoopbackAddr(t), "TimeoutMillis": 2000, "MaxBytes": 4096, "MaxConcurrent": 16, "ShutdownWaitMillis": 6000,
		"TLS": map[string]string{"CertFile": m.bin + "/api/server.crt", "KeyFile": m.bin + "/api/server.key"},
	}
}

func (m *museumLab) configFile(t *testing.T, cfg map[string]any) string {
	raw, err := yaml.Marshal(cfg)
	check(t, err)
	file := m.bin + "/" + uuid.NewV7().String() + ".yaml"
	write(t, file, raw)
	return file
}

func (m *museumLab) checkBudget(t *testing.T, cfg map[string]any) {
	live, ok := cfg["Postgres"].(postgres.Config)
	if !ok {
		t.Fatal("missing database settings")
	}
	pg := live
	for _, ms := range []int{600, 700} {
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
		check(t, err)
		pg.Address = l.Addr().String()
		cfg["Postgres"] = pg
		cfg["TimeoutMillis"] = ms
		p := startHostProc(t, hostProcConfig{dir: m.dir}, m.bin+"/editor", "-f", m.configFile(t, cfg))
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		err = p.WaitContext(ctx)
		cancel()
		tcp, ok := l.(*net.TCPListener)
		if !ok {
			t.Fatal("missing TCP listener")
		}
		check(t, tcp.SetDeadline(time.Now().Add(100*time.Millisecond)))
		conn, acceptErr := l.Accept()
		if conn != nil {
			check(t, conn.Close())
		}
		check(t, l.Close())
		if err == nil || (ms == 600) != (acceptErr != nil) || (ms == 600) != strings.Contains(p.Output(), "TimeoutMillis") || (ms == 700) && !strings.Contains(p.Output(), "postgres") {
			t.Fatalf("startup with %dms: %v, accept: %v, %s", ms, err, acceptErr, p.Output())
		}
	}
	cfg["Postgres"] = live
	cfg["TimeoutMillis"] = 2000
}

func (m *museumLab) serve(t *testing.T, name string, cfg map[string]any) string {
	t.Helper()
	base, p := m.start(t, m.dir, name, cfg)
	t.Cleanup(func() { stopHostProc(t, p, name, probe.Marker, m.token) })
	return base
}

func (m *museumLab) start(t *testing.T, dir, name string, cfg map[string]any) (string, *probe.Process) {
	t.Helper()
	addr, ok := cfg["ListenOn"].(string)
	if !ok {
		t.Fatal("missing listener address")
	}
	base := "https://" + addr
	p := startHostProc(t, hostProcConfig{dir: dir, client: m.client, readyURL: base, forbidden: []string{probe.Marker}}, m.bin+"/"+name, "-f", m.configFile(t, cfg))
	return base, p
}

func (m *museumLab) migrate(t *testing.T, dir, want string) {
	t.Helper()
	out, err := m.db.Migration(t, dir, "museum").CombinedOutput()
	got := strings.TrimSpace(string(out))
	assertLogsRedacted(t, got, probe.Marker)
	wantSuccess := strings.HasPrefix(want, "applied=")
	if got != want || (err == nil) != wantSuccess {
		t.Fatalf("migration: got %q (%v), want %q", got, err, want)
	}
}

func (m *museumLab) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := m.admin.Exec(t.Context(), query, args...)
	check(t, err)
}

func (m *museumLab) send(ctx context.Context, url, token, key, body string) probe.HTTPResult {
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return probe.HTTPResult{Err: err}
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return probe.SendWith(m.client, req, 4096)
}

func (m *museumLab) expect(t *testing.T, r probe.HTTPResult, status int, code string) {
	t.Helper()
	check(t, r.Err)
	assertLogsRedacted(t, string(r.Body), m.token, probe.Marker)
	if r.Status != status {
		t.Fatalf("want HTTP %d got %d %s", status, r.Status, r.Body)
	}
	if code != "" {
		var problem struct {
			Code   string `json:"code"`
			Status int    `json:"status"`
		}
		check(t, json.Unmarshal(r.Body, &problem))
		if r.Media != "application/problem+json" || problem.Code != code || problem.Status != status || strings.Contains(string(r.Body), "change") {
			t.Fatalf("expected %s problem got %s", code, r.Body)
		}
	}
}

func (m *museumLab) snapshot(t *testing.T, count int, title string) string {
	t.Helper()
	var ok bool
	var state string
	check(t, m.admin.QueryRow(t.Context(), `SELECT
 (SELECT count(*) FROM app.request_receipt)=$1 AND
 (SELECT count(*) FROM app.mail_deliveries)=$1 AND
 (SELECT count(*) FROM app.river_job)=$1 AND
 (SELECT count(*) FROM app.titles)=2 AND
 (SELECT revision=$1+1 AND title=$2 FROM app.titles WHERE locale='en') AND
 (SELECT revision=1 AND title='Galerie' FROM app.titles WHERE locale='fr') AND
 (SELECT count(*) FROM app.request_receipt r
 JOIN app.mail_deliveries d ON d.delivery_key='rename:'||(r.response->>'change')
 JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
 WHERE d.source_id=$3 AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail' AND j.state='available'
 AND r.tenant_id=$4 AND r.principal_id=$5 AND r.operation='exhibitions.rename')=$1,
 (SELECT coalesce(jsonb_agg(jsonb_build_array(r.idempotency_key,r.intent,r.response,d.delivery_id,j.id) ORDER BY j.id),'[]')::text
 FROM app.request_receipt r JOIN app.mail_deliveries d ON d.delivery_key='rename:'||(r.response->>'change')
 JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text)`, count, title, exhibitID, museumID, editorID).Scan(&ok, &state))
	if !ok {
		t.Fatalf("expected %d linked obligations, got %s", count, state)
	}
	return state
}

func (m *museumLab) edit(t *testing.T) {
	ctx := t.Context()
	key := uuid.NewV7().String()
	const intent = `{"revision":1,"title":"Glass"}`
	m.exec(t, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM museum_app")
	failed := m.send(ctx, m.first+renamePath, m.token, key, intent)
	m.expect(t, failed, 503, "dependency_unavailable")
	m.snapshot(t, 0, "Gallery")
	m.exec(t, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO museum_app")
	endpoints := []string{m.first, m.second}
	var responses [2]probe.HTTPResult
	check(t, postgrestest.ConcurrentWrites(ctx, m.admin, pgx.Identifier{"app", "request_receipt"}, 2, func(ctx context.Context, i int) error {
		responses[i] = m.send(ctx, endpoints[i]+renamePath, m.token, key, intent)
		return responses[i].Err
	}))
	for _, resp := range responses {
		m.expect(t, resp, 200, "")
	}
	if string(responses[0].Body) != string(responses[1].Body) {
		t.Fatal("replicas disagreed on election")
	}
	m.snapshot(t, 1, "Glass")
	m.expect(t, m.send(ctx, m.first+renamePath, m.token, uuid.NewV7().String(), intent), 409, "version_conflict")
	other := m.first + strings.Replace(renamePath, "/en/", "/fr/", 1)
	m.expect(t, m.send(ctx, other, m.token, key, intent), 422, "idempotency_payload_mismatch")
	m.exec(t, "UPDATE app.titles SET locale='it' WHERE locale='en'")
	m.expect(t, m.send(ctx, other, m.token, key, intent), 403, "forbidden")
	m.exec(t, "UPDATE app.titles SET locale='en' WHERE locale='it'")
	m.exec(t, "UPDATE app.editors SET subject='revoked'")
	m.expect(t, m.send(ctx, m.second+renamePath, m.token, key, intent), 403, "forbidden")
	m.expect(t, m.send(ctx, m.first+renamePath, m.token, key, `{"revision":1,"title":"Other"}`), 403, "forbidden")
	m.exec(t, "UPDATE app.editors SET subject='user'")
	m.expect(t, m.send(ctx, m.first+renamePath, m.token, key, `{"revision":1,"title":"Glass "}`), 422, "idempotency_payload_mismatch")
	m.lostCommit(t)
}

func (m *museumLab) lostCommit(t *testing.T) {
	const change = `{"revision":2,"title":"Stone"}`
	ctx := t.Context()
	key := uuid.NewV7().String()
	m.exec(t, `CREATE FUNCTION app.delay_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN PERFORM pg_advisory_xact_lock(109); RETURN NULL; END $$;
 CREATE CONSTRAINT TRIGGER delay_commit AFTER INSERT ON app.request_receipt DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION app.delay_commit();
 SELECT pg_advisory_lock(109);`)
	replies := make(chan probe.HTTPResult, 1)
	go func() { replies <- m.send(ctx, m.second+renamePath, m.token, key, change) }()
	pgtest.AwaitSQL(t, m.admin, time.Second, 5*time.Millisecond, `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='museum_app' AND lower(query)='commit' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	m.gate.Hold()
	m.exec(t, "SELECT pg_advisory_unlock(109)")
	m.gate.Wait(t)
	m.snapshot(t, 2, "Stone")
	var id string
	check(t, m.admin.QueryRow(ctx, `SELECT response->>'change' FROM app.request_receipt WHERE idempotency_key=$1`, key).Scan(&id))
	m.gate.Drop()
	m.expect(t, <-replies, 500, "outcome_unknown")
	m.exec(t, "DROP TRIGGER delay_commit ON app.request_receipt; DROP FUNCTION app.delay_commit()")
	m.expect(t, m.send(ctx, m.first+renamePath, m.token, uuid.NewV7().String(), `{"revision":3,"title":"Gold"}`), 200, "")
	state := m.snapshot(t, 3, "Gold")
	old := m.send(ctx, m.first+renamePath, m.token, key, change)
	m.expect(t, old, 200, "")
	current := m.send(ctx, m.first+reviewPath, m.token, "", "")
	m.expect(t, current, 200, "")
	var decision struct {
		Change   string `json:"change"`
		Revision int    `json:"revision"`
		Href     string `json:"href"`
	}
	check(t, json.Unmarshal(old.Body, &decision))
	var reviewed struct {
		Revision int    `json:"revision"`
		Title    string `json:"title"`
	}
	check(t, json.Unmarshal(current.Body, &reviewed))
	if id == "" || decision.Change != id || decision.Revision != 3 || decision.Href != reviewPath || reviewed.Revision != 4 || reviewed.Title != "Gold" || m.snapshot(t, 3, "Gold") != state {
		t.Fatalf("recovery %s vs current %s", old.Body, current.Body)
	}
}
