//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestMuseumUpgrade(t *testing.T) {
	previous, bin := copyMuseum(t, "editor"), t.TempDir()
	m := prepareMuseum(t, previous, bin)
	startEditor := func(dir, name string) (string, *probe.Process) {
		t.Helper()
		run(t, dir, "go", "build", "-mod=readonly", "-o", bin+"/"+name, "./editor")
		return m.start(t, dir, name, m.editorConfig(t, m.db.Config("museum_app")))
	}
	key := uuid.NewV7().String()
	rename := func(base string) probe.HTTPResult {
		return m.send(t.Context(), base+renamePath, m.token, key, `{"revision":1,"title":"Glass"}`)
	}

	previousURL, old := startEditor(previous, "previous-editor")
	decision := rename(previousURL)
	m.expect(t, decision, 200, "")
	stopHostProc(t, old, "previous-editor", probe.Marker, m.token)
	pending := m.snapshot(t, 1, "Glass")
	var deliveryID string
	var jobID int64
	check(t, m.admin.QueryRow(t.Context(), `SELECT d.delivery_id, j.id FROM app.request_receipt r
		JOIN app.mail_deliveries d ON d.delivery_key='rename:'||(r.response->>'change')
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE r.idempotency_key=$1 AND r.response=($2::jsonb - 'href') AND r.response->>'revision'='2'`,
		key, decision.Body).Scan(&deliveryID, &jobID))

	current := t.TempDir()
	check(t, os.CopyFS(current, os.DirFS(previous)))
	check(t, os.CopyFS(current+"/cmd/migrate", os.DirFS("testdata/museum-upgrade/cmd/migrate")))
	write(t, current+"/editor/replay.sql", read(t, "testdata/museum-upgrade/editor/replay.sql"))
	for _, want := range []string{"applied=1", "applied=0"} {
		m.migrate(t, current, want)
		var allowed bool
		check(t, m.admin.QueryRow(t.Context(), "SELECT can_replay FROM app.editors").Scan(&allowed))
		if !allowed || m.snapshot(t, 1, "Glass") != pending {
			t.Fatalf("%s: expected replay access with the original decision and pending mail", want)
		}
	}

	currentURL, editor := startEditor(current, "current-editor")
	m.exec(t, "UPDATE app.editors SET can_replay=false")
	rollbackURL, rollback := m.start(t, previous, "previous-editor", m.editorConfig(t, m.db.Config("museum_app")))
	exposed := rename(rollbackURL)
	m.expect(t, exposed, 200, "")
	if !bytes.Equal(exposed.Body, decision.Body) {
		t.Fatal("expected the incompatible editor to disclose the original decision after revocation")
	}
	stopHostProc(t, rollback, "previous-editor", probe.Marker, m.token)
	m.expect(t, rename(currentURL), 403, "forbidden")
	if m.snapshot(t, 1, "Glass") != pending {
		t.Fatal("denied replay changed the decision or pending mail")
	}
	m.exec(t, "UPDATE app.editors SET can_replay=true")
	replay := func() {
		t.Helper()
		reply := rename(currentURL)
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
		"Postgres": m.db.Config("museum_worker"), "MaxWorkers": 1, "Mail": provider.config("museum@museum.test"),
	})
	pgtest.AwaitSQLWhileRunning(t, m.admin, worker, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1 AND j.id=$2 AND d.status='sent' AND j.state='completed')`, deliveryID, jobID)
	stopHostProc(t, worker, "mail", provider.apiKey, "curator@museum.test")
	replay()
	stopHostProc(t, editor, "current-editor", probe.Marker, m.token)
	var intact bool
	check(t, m.admin.QueryRow(t.Context(), `SELECT (SELECT idempotency_key=$1 FROM app.request_receipt)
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
	fixture := l.root + "/tests/integration/notes"
	verify, ok := strings.CutSuffix(strings.TrimSpace(string(read(t, fixture+"/verify.sql"))), ";")
	if !ok {
		t.Fatal("expected a terminated verification query")
	}
	write(t, n.checkout+"/tests/integration/notes/verify.sql", []byte(verify+`
AND has_column_privilege('notes_app','app.note','byline','SELECT')
AND NOT has_column_privilege('notes_app','app.note','byline','UPDATE')
AND pg_typeof((NULL::app.note).byline)='text'::regtype;`))
	write(t, n.checkout+"/tests/integration/notes/migrations/00005_byline.sql", []byte(`-- +goose Up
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
	write(t, n.checkout+"/tests/integration/notes/internal/notes/projection.go", read(t, fixture+"/integration/upgrade/projection.go.txt"))
	revision := n.commit(t)
	n.app = n.checkout + "/notes"
	n.compile(t, n.checkout, n.app, "build", "-tags=integration", "./tests/integration/notes/integration")
	digest := func(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }
	d := delivery{path: l.scratch + "/release", revision: revision, image: digest(read(t, n.app)), runtime: l.runtime}
	n.compile(t, n.checkout, d.path+"/migrate", "build", "./tests/integration/notes/cmd/migrate")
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
	if !t.Run("TestDDLTimeout", func(t *testing.T) {
		const outcome = "migration_failed stage=goose version=5 sqlstate=55P03"
		job := l.prepareJob(t, d)
		observer := l.startProbe(t, "TestDDLTimeout")
		waitLog(t, observer, "table held")
		docker(t, "start", job)
		got := expectExit(t, job, 1)
		var state struct{ StartedAt, FinishedAt time.Time }
		check(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .State}}", job)), &state))
		runtime := state.FinishedAt.Sub(state.StartedAt)
		if runtime <= 0 || runtime > 35*time.Second || got != outcome {
			t.Fatalf("expected %s within the migration deadline", outcome)
		}
		result(t, observer, "TestDDLTimeout")
		l.assertDB(t, "SELECT array_agg(version ORDER BY version)=ARRAY[1,2,3,4]::bigint[] FROM migrations.applied_checksums")
	}) {
		return
	}
	next.scratch = t.TempDir()
	next.configPath = next.checkout + "/tests/integration/notes/integration/notes.yaml"
	for _, dir := range []string{"notes_app", "valkey"} {
		check(t, os.CopyFS(next.scratch+"/"+dir, os.DirFS(l.scratch+"/"+dir)))
	}
	previous := *l
	previous.configPath = l.checkout + "/tests/integration/notes/integration/notes.yaml"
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
	t.Run("postconditions", func(t *testing.T) {
		for _, change := range []struct{ apply, restore string }{
			{"REVOKE SELECT (byline) ON app.note FROM notes_app", "GRANT SELECT (byline) ON app.note TO notes_app"},
			{"ALTER TABLE app.note DROP CONSTRAINT note_pkey, ADD PRIMARY KEY (space_id,id,title)", "ALTER TABLE app.note DROP CONSTRAINT note_pkey, ADD PRIMARY KEY (space_id,id)"},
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
}

func (l *lab) assertDB(t *testing.T, sql string) {
	t.Helper()
	if l.psql(t, "notes", sql+";") != "t" {
		t.Fatal("unexpected catalog or persisted values")
	}
}
