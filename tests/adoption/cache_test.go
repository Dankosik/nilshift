//go:build integration

package adoption_test

import (
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

const valkeyImage = probe.ValkeyImage

func (l *lab) cachePasswords(t *testing.T) {
	t.Helper()
	display, admin := probe.Password(), probe.Password()
	write(t, l.scratch+"/notes_app/cache", display)
	write(t, l.scratch+"/probe/notes_display", display)
	write(t, l.scratch+"/probe/valkey_admin", admin)
	acl := probe.DisplayACL(map[string][]byte{"notes": display}) + fmt.Sprintf("user operator on #%x ~* &* +@all\n", sha256.Sum256(admin))
	write(t, l.scratch+"/valkey/users.acl", []byte(acl))
}

func (l *lab) startCache(t *testing.T) string {
	t.Helper()
	l.cachePasswords(t)
	return l.startValkey(t, "/valkey.conf")
}

func (l *lab) startValkey(t *testing.T, args ...string) string {
	t.Helper()
	return l.start(t, "999:1000", "valkey-server", []string{
		"--mount", bind(l.scratch+"/valkey", "/server"),
		"--mount", bind(l.checkout+"/deploy/valkey.conf", "/valkey.conf"), "--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--memory", "128m",
	}, valkeyImage, args...)
}

func TestCache(t *testing.T) {
	l := newLab(t)
	l.prepareBase(t)
	l.configure(t, composition{Postgres: true, Cache: true})
	l.startPostgres(t, "notes")
	l.migrate(t, "notes", "applied=4")
	l.migrate(t, "notes", "applied=0")
	l.seedMembers(t)
	l.psql(t, "notes", `GRANT CONNECT ON DATABASE notes TO notes_app;
 CREATE EXTENSION pg_stat_statements;
 INSERT INTO app.note(space_id,id,title) SELECT 1,id,'item-'||id FROM generate_series(1,120) id;`)
	cache := l.startCache(t)
	write(t, l.scratch+"/hosts", []byte("127.0.0.1 valkey.test other.test\n"))
	if !t.Run("client", func(t *testing.T) { l.probe(t, "TestValkey", withHosts()) }) {
		return
	}
	a, b := l.serve(t), l.another(t, "8083", false)
	l.probe(t, "TestCacheReplicasReady")
	t.Run("display", func(t *testing.T) {
		bin := l.scratch + "/display"
		l.compile(t, l.checkout, bin, "build", "./tests/integration/notes/cmd/display")
		cfg := readNotesConfig(t, l.configPath)
		cfg.ListenOn = "127.0.0.1:8086"
		cfg.Postgres = nil
		path := l.scratch + "/immutable.yaml"
		writeNotesConfig(t, path, cfg)
		immutable := l.start(t, "65532:65532", "/app", []string{
			"--mount", bind(bin, "/app"), "--mount", bind(path, "/config/service.yaml"),
			"--mount", bind(l.scratch+"/notes_app/ca.crt", "/run/notes/ca.crt"),
			"--mount", bind(l.scratch+"/notes_app/cache", "/run/notes/cache"),
		}, l.runtime, "-f", "/config/service.yaml")
		l.probe(t, "TestDisplay")
		stop(t, immutable)
	})
	t.Run("pause", func(t *testing.T) { l.probe(t, "TestPause") })
	t.Run("deniedWrites", func(t *testing.T) {
		l.probe(t, "TestCacheWriteFailure")
		requireCacheFailure(t, a, "set", "denied", "permission")
	})
	stop(t, cache)
	t.Run("outage", func(t *testing.T) {
		l.probe(t, "TestOffline")
		requireCacheFailure(t, a, "get", "error", "")
	})
	docker(t, "start", cache)
	t.Run("recovery", func(t *testing.T) { l.probe(t, "TestCacheRecovery") })
	l.psql(t, "notes", "INSERT INTO app.note(space_id,id,title) SELECT 1,id,'item-'||id FROM generate_series(201,210) id;")
	checkCacheLogs(t, stop(t, a))
	checkCacheLogs(t, stop(t, b))
	if !t.Run("rotation", func(t *testing.T) { l.rotate(t, cache) }) {
		return
	}
	t.Run("term", func(t *testing.T) { l.blocked(t, "TestTerm", 0) })
	t.Run("kill", func(t *testing.T) { l.blocked(t, "TestKill", 137) })
	t.Run("afterKill", func(t *testing.T) {
		replacement := l.serve(t)
		l.probe(t, "TestAfterKill")
		stop(t, replacement)
	})
	stop(t, cache)
	check(t, probe.StopPostgres(l.pg))
}

func requireCacheFailure(t *testing.T, app, command, outcome, cause string) {
	t.Helper()
	logs := docker(t, "logs", app)
	assertLogsRedacted(t, logs, "local:notes:", "NOPERM", "connection refused", probe.Marker)
	for line := range strings.Lines(logs) {
		var event struct {
			Msg     string `json:"msg"`
			Command string `json:"command"`
			Outcome string `json:"outcome"`
			Cause   string `json:"cause"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Msg == "valkey" &&
			event.Command == command && event.Outcome == outcome && event.Cause == cause {
			return
		}
	}
	t.Fatalf("missing cache failure %s/%s with cause %q in Notes logs", command, outcome, cause)
}

func checkCacheLogs(t *testing.T, logs string) {
	t.Helper()
	var sawRequest bool
	for line := range strings.Lines(logs) {
		var event struct {
			Message string `json:"msg"`
			Outcome string `json:"outcome"`
			Phase   string `json:"phase"`
			Panic   bool   `json:"panic"`
		}
		if json.Unmarshal([]byte(line), &event) == nil {
			if event.Message == "http request" {
				sawRequest = true
			}
			if event.Panic {
				t.Error("unexpected application panic during cache operation")
			}
			if (event.Phase == "commit" || event.Phase == "write") && (event.Outcome == "outcome_unknown" || event.Outcome == "aborted" || event.Outcome == "failed" || event.Outcome == "timeout") {
				t.Errorf("unexpected write outcome: %s %s", event.Phase, event.Outcome)
			}
		}
	}
	if !sawRequest {
		t.Error("missing HTTP request events in cache service output")
	}
}

func TestCacheAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/valkey.conf"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{
		"service", "cache/redis", "telemetry", "cache/sharedread",
		"cache/valkeyview", "proc", "rpc/peer/peertest", "rpc/peer/rpctls", "internal/drain", "internal/httpassembly", "internal/httpscheck", "internal/runtimemetrics",
	} {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
	}
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, "internal", "platform", "web"), filepath.Join(dir, "internal", "platform", "web"), map[string]bool{
		"bearerapi": true, "bearerhttp": true, "browserapi": true, "pgapi": true,
	})
	for _, sub := range [][]string{{"cmd", "display"}, {"internal", "display"}, {"internal", "title"}} {
		dst := append([]string{dir, "services", "notes"}, sub...)
		src := append([]string{root, "tests", "integration", "notes"}, sub...)
		check(t, os.CopyFS(filepath.Join(dst...), os.DirFS(filepath.Join(src...))))
	}
	rewriteProduct(t, dir, pathRewrite{old: "example.com/backend/tests/integration/notes", new: "example.org/acme/services/notes"})

	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir)
	run(t, dir, "go", "mod", "verify")
	verifyAdoptedCommands(t, dir, binDir, []adoptedCommandSpec{
		{
			name:       "display",
			pkg:        "./services/notes/cmd/display",
			forbidMods: []string{"github.com/jackc/pgx/v5", "github.com/coreos/go-oidc/v3"},
		},
	})
	result := adoptiontest.RunGoTestResult(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./internal/platform/cache/redis/...", "./internal/platform/cache/sharedread", "./internal/platform/cache/valkeyview", "./services/notes/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/redis", Test: "TestNewClientRejectsInvalidConfig"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/redis", Test: "TestTransportOverridesRejected"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/notes/internal/display", Test: "TestDisplayCacheFailureSignals"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/sharedread", Test: "TestAdmissionAfterCancellation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/sharedread", Test: "TestCanceledSubscribers"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/sharedread", Test: "TestTwoViewsOneSource"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/valkeyview", Test: "TestCacheAside"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/valkeyview", Test: "TestCacheWarningCauses"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/cache/valkeyview", Test: "TestCloseDetached"},
	)
	t.Logf("rewritten Notes and cache client executed %d packages (%d tests/subtests)", len(result.Packages), len(result.Tests))
	path := dir + "/services/notes/cmd/display/display.yaml"
	cfg := readNotesConfig(t, path)
	cfg.ListenOn = freeLoopbackAddr(t)
	writeNotesConfig(t, path, cfg)
	url := "http://" + cfg.ListenOn
	proc := startHostProc(t, hostProcConfig{readyURL: url}, binDir+"/display", "-f", path)
	for _, route := range []string{"get", "display", "rename"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/notes/"+route, strings.NewReader(`{"id":1}`))
		check(t, err)
		req.Header.Set("Content-Type", "application/json")
		res := probe.Send(req, 4096)
		check(t, res.Err)
		if route == "rename" {
			if res.Status != 404 {
				t.Fatal("immutable source exposed rename")
			}
		} else if res.Status != 200 || string(res.Body) != `{"title":"local","revision":1}` {
			t.Fatalf("immutable %s failed: %d", route, res.Status)
		}
	}
	stopHostProc(t, proc, "display")
}
