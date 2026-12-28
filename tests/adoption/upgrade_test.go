//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestMuseumUpgrade(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	previous, current, bin := t.TempDir(), t.TempDir(), t.TempDir()
	check(t, os.CopyFS(previous, os.DirFS("testdata/museum")))
	check(t, os.CopyFS(previous+"/internal/platform", os.DirFS(root+"/internal/platform")))
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", "dev/generate/bearer.tmpl"} {
		write(t, previous+"/"+file, read(t, root+"/"+file))
	}
	write(t, previous+"/editor/api/oapi-codegen.yaml", read(t, root+"/dev/generate/bearer.yaml"))
	rewriteProductModule(t, previous, "example.org/museum")
	regenerateOpenAPI(t, root, previous+"/editor")

	db := pgtest.StartFrom(t, previous)
	db.Provision(t, previous, "museum", "app,worker")
	admin := adoptionAdmin(t, db, "museum")

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(probe.IssueTLS(t, bin, "api")) {
		t.Fatal("missing API roots")
	}
	client := &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}}
	t.Cleanup(client.CloseIdleConnections)
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "web", Audience: "api"}
	m := &museumLab{bin: bin, admin: admin, client: client, token: issuer.AccessToken(t, profile, "user", "titles:edit")}
	m.exec(t, "INSERT INTO app.editors VALUES ($1,$2,'user',$3)", museumID, issuer.URL, editorID)
	m.exec(t, "INSERT INTO app.exhibitions VALUES ($1,$2,true)", exhibitID, museumID)
	m.exec(t, "INSERT INTO app.titles VALUES ($1,$2,'en',1,'Gallery'),($1,$2,'fr',1,'Galerie')", museumID, exhibitID)
	m.exec(t, "INSERT INTO app.contacts VALUES ($1,'curator@museum.test')", exhibitID)
	cfg := m.config(t, db.Config("museum_app"))
	cfg["Identity"] = identity.BearerConfig{TrustSource: issuer.TrustSource(t), Profile: profile}
	config := m.configFile(t, cfg)
	addr, ok := cfg["ListenOn"].(string)
	if !ok {
		t.Fatal("missing editor listener address")
	}
	base := "https://" + addr
	startEditor := func(dir, name string) *probe.Process {
		t.Helper()
		run(t, dir, "go", "build", "-mod=readonly", "-o", bin+"/"+name, "./editor")
		return startHostProc(t, hostProcConfig{dir: dir, client: client, readyURL: base, forbidden: []string{probe.Marker}}, bin+"/"+name, "-f", config)
	}
	key := uuid.NewV7().String()
	rename := func() probe.HTTPResult {
		return m.send(t.Context(), base+renamePath, m.token, key, `{"revision":1,"title":"Glass"}`)
	}

	old := startEditor(previous, "previous-editor")
	decision := rename()
	m.expect(t, decision, 200, "")
	stopHostProc(t, old, "previous-editor", probe.Marker, m.token)
	pending := m.snapshot(t, 1, "Glass")
	var deliveryID string
	var jobID int64
	check(t, admin.QueryRow(t.Context(), `SELECT d.delivery_id, j.id FROM app.request_receipt r
		JOIN app.mail_deliveries d ON d.delivery_key='rename:'||(r.response->>'change')
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE r.idempotency_key=$1 AND r.response=($2::jsonb - 'href') AND r.response->>'revision'='2'`,
		key, decision.Body).Scan(&deliveryID, &jobID))

	check(t, os.CopyFS(current, os.DirFS(previous)))
	write(t, current+"/cmd/migrate/00008_replay.sql", []byte("-- +goose Up\nALTER TABLE app.editors ADD COLUMN can_replay boolean NOT NULL DEFAULT true;\n"))
	recovery := current + "/editor/rename.go"
	source := read(t, recovery)
	predicate := []byte("WHERE e.museum=$1")
	if bytes.Count(source, predicate) != 1 {
		t.Fatal("expected a single editor replay predicate")
	}
	write(t, recovery, bytes.Replace(source, predicate, []byte("WHERE e.can_replay AND e.museum=$1"), 1))
	for _, want := range []string{"applied=1", "applied=0"} {
		out, err := db.Migration(t, current, "museum").CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != want {
			t.Fatalf("migration: %s %v, want %s", out, err, want)
		}
		var allowed bool
		check(t, admin.QueryRow(t.Context(), "SELECT can_replay FROM app.editors").Scan(&allowed))
		if !allowed || m.snapshot(t, 1, "Glass") != pending {
			t.Fatalf("%s: expected replay access with the original decision and pending mail", want)
		}
	}

	editor := startEditor(current, "current-editor")
	m.exec(t, "UPDATE app.editors SET can_replay=false")
	m.expect(t, rename(), 403, "forbidden")
	if m.snapshot(t, 1, "Glass") != pending {
		t.Fatal("denied replay changed the decision or pending mail")
	}
	m.exec(t, "UPDATE app.editors SET can_replay=true")
	replay := func() {
		t.Helper()
		reply := rename()
		m.expect(t, reply, 200, "")
		if !bytes.Equal(reply.Body, decision.Body) {
			t.Fatal("new editor changed the original reply")
		}
	}
	replay()
	if m.snapshot(t, 1, "Glass") != pending {
		t.Fatal("replay changed the decision or pending mail")
	}

	run(t, current, "go", "build", "-mod=readonly", "-o", bin+"/mail", "./cmd/mail")
	provider := startAdoptedResendStub(t)
	worker := startAdopted(t, current, bin, "mail", hostProcConfig{}, map[string]any{
		"Postgres": db.Config("museum_worker"), "MaxWorkers": 1, "Mail": provider.config("museum@museum.test"),
	})
	pgtest.AwaitSQLWhileRunning(t, admin, worker, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1 AND j.id=$2 AND d.status='sent' AND j.state='completed')`, deliveryID, jobID)
	stopHostProc(t, worker, "mail", provider.apiKey, "curator@museum.test")
	replay()
	stopHostProc(t, editor, "current-editor", probe.Marker, m.token)
	var intact bool
	check(t, admin.QueryRow(t.Context(), `SELECT (SELECT idempotency_key=$1 FROM app.request_receipt)
		AND (SELECT delivery_id=$2 AND status='sent' FROM app.mail_deliveries)
		AND (SELECT id=$3 AND state='completed' FROM app.river_job)`, key, deliveryID, jobID).Scan(&intact))
	if !intact {
		t.Fatal("replay replaced the original receipt, delivery or job")
	}
	message, found, count := provider.byKey(deliveryID)
	if !found || count != 1 || message.calls != 1 || !slices.Equal(message.To, []string{"curator@museum.test"}) ||
		!strings.Contains(message.Text, exhibitID) {
		t.Fatal("expected one notice to the curator for the renamed exhibition")
	}
}

func (l *lab) commit(t *testing.T) string {
	t.Helper()
	run(t, l.checkout, "git", "add", "--all")
	run(t, l.checkout, "git", "-c", "user.name=Fixture", "-c", "user.email=data@example.invalid", "commit", "-qm", "Data fixture")
	return run(t, l.checkout, "git", "rev-parse", "HEAD")
}

type delivery struct {
	path, revision, image, runtime string
}

func (l *lab) successor(t *testing.T) (*lab, delivery) {
	t.Helper()
	n := *l
	n.checkout = l.scratch + "/successor"
	run(t, l.root, "git", "clone", "-q", "--no-local", l.checkout, n.checkout)
	fixture := l.root + "/examples/notes"
	verify, ok := strings.CutSuffix(strings.TrimSpace(string(read(t, fixture+"/verify.sql"))), ";")
	if !ok {
		t.Fatal("expected a terminated verification query")
	}
	write(t, n.checkout+"/examples/notes/verify.sql", []byte(verify+`
AND has_column_privilege('notes_app','app.note','byline','SELECT')
AND NOT has_column_privilege('notes_app','app.note','byline','UPDATE')
AND pg_typeof((NULL::app.note).byline)='text'::regtype;`))
	write(t, n.checkout+"/examples/notes/migrations/00005_byline.sql", []byte(`-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION app.byline_label() RETURNS text LANGUAGE plpgsql AS $label$
BEGIN
    RETURN '/*';
END;
$label$;
-- +goose StatementEnd
ALTER TABLE app.note ADD COLUMN byline text;
GRANT SELECT (byline) ON app.note TO notes_app;
-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('COMMENT ON COLUMN app.note.byline IS %L', app.byline_label());
END;
$$;
-- +goose StatementEnd
`))
	write(t, n.checkout+"/examples/notes/internal/notes/projection.go", read(t, fixture+"/integration/upgrade/projection.go.txt"))
	revision := n.commit(t)
	n.app = n.checkout + "/notes"
	n.compile(t, n.checkout, n.app, "build", "-tags=integration", "./examples/notes/integration")
	digest := func(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }
	d := delivery{path: l.scratch + "/release", revision: revision, image: digest(read(t, n.app)), runtime: l.runtime}
	n.compile(t, n.checkout, d.path+"/migrate", "build", "./examples/notes/cmd/migrate")
	return &n, d
}

func (l *lab) releaseJob(t *testing.T, d delivery) string {
	t.Helper()
	id := l.prepareJob(t, d)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareJob(t *testing.T, d delivery) string {
	t.Helper()
	return l.create(t, "65532:65532", "/release/migrate", []string{
		"--mount", bind(d.path, "/release"), "--mount", bind(l.scratch+"/notes_migrator", "/run/migration"),
		"-e", "DATA_CA_FILE=/run/migration/ca.crt", "-e", "DATA_PASSWORD_FILE=/run/migration/password", "-e", "DATA_ADDRESS=127.0.0.1:5432",
	}, d.runtime)
}

func containerHasLog(ctx context.Context, id string, needle []byte) (bool, error) {
	out, err := exec.CommandContext(ctx, "docker", "logs", id).CombinedOutput()
	if err != nil {
		return false, err
	}
	return bytes.Contains(out, needle), nil
}

func waitLog(t *testing.T, id, needle string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	target := []byte(needle)
	pending := errors.New("log barrier not yet observed")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		found, err := containerHasLog(ctx, id, target)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if found {
			return struct{}{}, nil
		}
		running, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Running}}", id).Output()
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if strings.TrimSpace(string(running)) != "true" {
			if foundAfterExit, logErr := containerHasLog(ctx, id, target); logErr == nil && foundAfterExit {
				return struct{}{}, nil
			}
			return struct{}{}, backoff.Permanent(errors.New("isolated observer exited"))
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("missing barrier %s in isolated observer: %v", needle, err)
	}
}

func (l *lab) upgrade(t *testing.T) {
	next, d := l.successor(t)
	t.Logf("Notes linux/%s previous=sha256:%x revision=%s successor=%s migration=sha256:%x",
		l.arch, sha256.Sum256(read(t, l.app)), d.revision, d.image, sha256.Sum256(read(t, d.path+"/migrate")))
	l.probe(t, "TestSeedUpgrade")
	if !t.Run("preflight", func(t *testing.T) {
		out := expectExit(t, next.another(t, "5432", false), 1)
		if !strings.Contains(out, `"phase":"ready"`) || !strings.Contains(out, `"outcome":"unavailable"`) ||
			!strings.Contains(out, `"cause":"`+pgerrcode.UndefinedColumn+`"`) ||
			strings.Contains(out, "notes phase=") || strings.Contains(out, "listen_failed") {
			t.Fatal("candidate did not reject its projection before serving")
		}
	}) {
		return
	}
	for _, trial := range []struct{ name, outcome string }{
		{"TestDDLTimeout", "migration_failed stage=goose version=5 sqlstate=55P03"},
		{"TestLostLock", "migration_session stage=goose version=5 sqlstate=57P01"},
	} {
		name := trial.name
		if !t.Run(name, func(t *testing.T) {
			job := l.prepareJob(t, d)
			observer := l.startProbe(t, name)
			waitLog(t, observer, "table held")
			docker(t, "start", job)
			got := expectExit(t, job, 1)
			var state struct{ StartedAt, FinishedAt time.Time }
			check(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .State}}", job)), &state))
			runtime := state.FinishedAt.Sub(state.StartedAt)
			if runtime <= 0 || runtime > 35*time.Second || got != trial.outcome {
				t.Fatalf("expected %s within the migration deadline", trial.outcome)
			}
			result(t, observer, name)
			l.assertDB(t, "SELECT array_agg(version ORDER BY version)=ARRAY[1,2,3,4]::bigint[] FROM migrations.applied_checksums")
		}) {
			return
		}
	}
	next.scratch = t.TempDir()
	next.configPath = next.checkout + "/examples/notes/integration/notes.yaml"
	for _, dir := range []string{"notes_app", "valkey"} {
		check(t, os.CopyFS(next.scratch+"/"+dir, os.DirFS(l.scratch+"/"+dir)))
	}
	previous := *l
	previous.configPath = l.checkout + "/examples/notes/integration/notes.yaml"
	cache := previous.startCache(t)
	write(t, next.scratch+"/notes_app/cache", read(t, previous.scratch+"/notes_app/cache"))
	prior := previous.prepareReplica(t, "8085", false)
	app := next.prepareReplica(t, "8086", false)
	adjacent := l.prepareProbe(t, "TestAdjacent")
	a, b := l.prepareJob(t, d), l.prepareJob(t, d)
	observer := l.startProbe(t, "TestUpgrade")
	if !t.Run("concurrent", func(t *testing.T) {
		waitLog(t, observer, "old reader ready")
		docker(t, "start", a, b)
		waitLog(t, observer, "expanded schema ready")
		replies := []string{expectExit(t, a, 0), expectExit(t, b, 0)}
		slices.Sort(replies)
		if !slices.Equal(replies, []string{"applied=0", "applied=1"}) {
			t.Fatal("expected a single applied migration")
		}
		l.assertDB(t, `SELECT app.byline_label()='/*' AND col_description(attrelid,attnum)='/*'
			FROM pg_attribute WHERE attrelid='app.note'::regclass AND attname='byline'`)
	}) {
		return
	}
	t.Run("compatible", func(t *testing.T) {
		l.psql(t, "notes", "CREATE EXTENSION pg_stat_statements;")
		docker(t, "start", prior, app, adjacent)
		result(t, adjacent, "TestAdjacent", "cold", "warm", "forward", "rollback")
		result(t, observer, "TestUpgrade")
		l.migrate(t, "notes", "migration_history")
		stop(t, app)
		stop(t, prior)
		t.Run("cacheHistory", func(t *testing.T) {
			next.cachePasswords(t)
			restored := next.startValkey(t, "/valkey.conf", "--tls-port", "6381")
			password := read(t, next.scratch+"/notes_app/cache")
			write(t, l.scratch+"/probe/restored_display", password)
			write(t, previous.scratch+"/notes_app/cache", password)
			for _, build := range []*lab{next, &previous} {
				cfg := readNotesConfig(t, build.configPath)
				cfg.Cache.Address = "127.0.0.1:6381"
				build.configPath = build.scratch + "/restored.yaml"
				writeNotesConfig(t, build.configPath, cfg)
			}
			current := next.another(t, "8086", false)
			rollback := previous.another(t, "8085", false)
			l.probe(t, "TestCacheHistory")
			stop(t, current)
			stop(t, rollback)
			stop(t, restored)
		})
		stop(t, cache)
		old := l.another(t, "8085", false)
		l.probe(t, "TestReturn")
		stop(t, old)
	})
	t.Run("history", func(t *testing.T) {
		for _, change := range []struct{ apply, restore string }{
			{"UPDATE migrations.goose_db_version SET is_applied=false WHERE version_id=2", "UPDATE migrations.goose_db_version SET is_applied=true WHERE version_id=2"},
			{"UPDATE migrations.goose_db_version SET version_id=9 WHERE version_id=1", "UPDATE migrations.goose_db_version SET version_id=1 WHERE version_id=9"},
			{"INSERT INTO migrations.goose_db_version(version_id,is_applied) VALUES(6,true)", "DELETE FROM migrations.goose_db_version WHERE version_id=6"},
			{"ALTER TABLE migrations.goose_db_version RENAME TO missing", "ALTER TABLE migrations.missing RENAME TO goose_db_version"},
		} {
			func() {
				l.psql(t, "notes", change.apply+";")
				defer l.psql(t, "notes", change.restore+";")
				got := expectExit(t, l.releaseJob(t, d), 1)
				if got != "migration_history" {
					t.Fatal("corrupt migration prefix did not block release")
				}
			}()
		}
		if expectExit(t, l.releaseJob(t, d), 0) != "applied=0" {
			t.Fatal("restored snapshot did not verify")
		}
	})
	t.Run("postconditions", func(t *testing.T) {
		for _, change := range []struct{ apply, restore string }{
			{"REVOKE SELECT (subtitle) ON app.note FROM notes_app", "GRANT SELECT (subtitle) ON app.note TO notes_app"},
			{"REVOKE SELECT (byline) ON app.note FROM notes_app", "GRANT SELECT (byline) ON app.note TO notes_app"},
			{"REVOKE UPDATE (lock_anchor) ON app.space_member FROM notes_app", "GRANT UPDATE (lock_anchor) ON app.space_member TO notes_app"},
			{"GRANT UPDATE (can_edit) ON app.space_member TO notes_app", "REVOKE UPDATE (can_edit) ON app.space_member FROM notes_app"},
			{"GRANT DELETE ON app.space_member TO notes_app", "REVOKE DELETE ON app.space_member FROM notes_app"},
			{"ALTER TABLE app.space_member DISABLE TRIGGER keep_member_identity", "ALTER TABLE app.space_member ENABLE TRIGGER keep_member_identity"},
			{"ALTER TABLE app.space_member DROP CONSTRAINT space_member_space_id_actor_key", "ALTER TABLE app.space_member ADD UNIQUE (space_id,actor)"},
			{"GRANT UPDATE (space_id) ON app.note TO notes_app", "REVOKE UPDATE (space_id) ON app.note FROM notes_app"},
			{"GRANT INSERT (space_id,id,title) ON app.note TO notes_app", "REVOKE INSERT (space_id,id,title) ON app.note FROM notes_app"},
			{"GRANT UPDATE (title) ON app.edit TO notes_app", "REVOKE UPDATE (title) ON app.edit FROM notes_app"},
			{"ALTER TABLE app.note DROP CONSTRAINT note_pkey, ADD PRIMARY KEY (space_id,id,title)", "ALTER TABLE app.note DROP CONSTRAINT note_pkey, ADD PRIMARY KEY (space_id,id)"},
			{"ALTER TABLE app.edit DROP CONSTRAINT edit_pkey, ADD PRIMARY KEY (space_id,actor,op,note_id)", "ALTER TABLE app.edit DROP CONSTRAINT edit_pkey, ADD PRIMARY KEY (space_id,actor,op)"},
		} {
			func() {
				l.psql(t, "notes", change.apply+";")
				defer l.psql(t, "notes", change.restore+";")
				got := expectExit(t, l.releaseJob(t, d), 1)
				if got != `migration_postconditions check=Base.VerifySQL cause="expected true"` {
					t.Fatal("empty Up hid a grant or primary-key change")
				}
			}()
		}
		if expectExit(t, l.releaseJob(t, d), 0) != "applied=0" {
			t.Fatal("repaired deployment did not verify")
		}
	})
	t.Run("faults", func(t *testing.T) { l.rehearseFailures(t, next) })
}

func (l *lab) rehearseFailures(t *testing.T, next *lab) {
	rebuild := func() {
		t.Helper()
		l.compile(t, l.checkout, l.scratch+"/migrate", "build", "./examples/notes/cmd/migrate")
	}
	dir := l.checkout + "/examples/notes/migrations"
	file := filepath.Join(dir, "00005_byline.sql")
	write(t, file, read(t, next.checkout+"/examples/notes/migrations/00005_byline.sql"))
	write(t, l.checkout+"/examples/notes/verify.sql", read(t, next.checkout+"/examples/notes/verify.sql"))
	rebuild()
	l.migrate(t, "notes", "applied=0")
	contents := read(t, file)
	write(t, file, append(contents, '\n'))
	rebuild()
	l.migrate(t, "notes", "migration_history")
	write(t, file, contents)
	rebuild()
	l.migrate(t, "notes", "applied=0")
	write(t, filepath.Join(dir, "00006_regular.sql"), []byte("-- +goose Up\nCREATE TABLE app.marker(v bigint);\nINSERT INTO app.marker SELECT 1/count(*) FROM app.note WHERE id=90;\n"))
	rebuild()
	l.migrate(t, "notes", "migration_failed stage=goose version=6 sqlstate=22012")
	l.assertDB(t, "SELECT to_regclass('app.marker') IS NULL AND (SELECT max(version_id)=5 FROM migrations.goose_db_version) AND (SELECT max(version)=5 FROM migrations.applied_checksums)")
	l.psql(t, "notes", "INSERT INTO app.note(space_id,id,title) VALUES(1,90,'marker');")
	l.migrate(t, "notes", "applied=1")
	l.migrate(t, "notes", "applied=0")
	l.assertDB(t, "SELECT count(*)=1 AND min(v)=1 FROM app.marker")
	l.psql(t, "notes", "INSERT INTO app.marker(v) SELECT v FROM app.marker;")
	write(t, filepath.Join(dir, "00007_duplicate.sql"), []byte("-- +goose NO TRANSACTION\n-- +goose Up\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_duplicated ON app.marker (v);\n"))
	rebuild()
	l.migrate(t, "notes", "migration_failed stage=goose version=7 sqlstate=23505")
	l.assertDB(t, `SELECT NOT indisvalid AND NOT indisready AND indislive AND indisunique
   AND pg_get_indexdef(indexrelid,1,true)='v'
   AND (SELECT relowner='notes_migrator'::regrole FROM pg_class WHERE oid=indexrelid)
   AND NOT EXISTS(SELECT FROM pg_constraint WHERE conindid=indexrelid)
   AND (SELECT max(version_id)=6 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_duplicated'::regclass AND indrelid='app.marker'::regclass`)
	l.migrate(t, "notes", "migration_postconditions")
	l.psql(t, "notes", "DROP INDEX CONCURRENTLY app.idx_duplicated;")
	l.psql(t, "notes", "DELETE FROM app.marker WHERE ctid=(SELECT ctid FROM app.marker LIMIT 1);")
	l.migrate(t, "notes", "applied=1")
	l.assertDB(t, `SELECT indisvalid AND indisready AND indislive AND indisunique
   AND pg_get_indexdef(indexrelid,1,true)='v' AND (SELECT max(version_id)=7 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_duplicated'::regclass AND indrelid='app.marker'::regclass`)
}

func (l *lab) assertDB(t *testing.T, sql string) {
	t.Helper()
	if l.psql(t, "notes", sql+";") != "t" {
		t.Fatal("unexpected catalog or persisted values")
	}
}
