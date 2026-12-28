//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestMuseumAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir, bin := t.TempDir(), t.TempDir()
	check(t, os.CopyFS(dir, os.DirFS("testdata/museum")))
	check(t, os.CopyFS(dir+"/internal/platform", os.DirFS(root+"/internal/platform")))
	for _, name := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", "deploy/reader.sql", "deploy/valkey.conf", "dev/generate/bearer.tmpl", "dev/generate/main.go"} {
		write(t, dir+"/"+name, read(t, root+"/"+name))
	}
	write(t, dir+"/editor/api/oapi-codegen.yaml", read(t, root+"/dev/generate/bearer.yaml"))
	rewriteProductModule(t, dir, "example.org/museum")
	t.Setenv("PATH", filepath.Join(root, ".tools", "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, service := range []string{"editor", "display"} {
		run(t, dir, "go", "run", "./dev/generate", "generate", "http", service+"/api")
		run(t, dir, "go", "run", "./dev/generate", "check", "http", service+"/api")
	}
	assertNoTemplateReferences(t, dir)
	adoptiontest.Product(t, dir)
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-count=1", "-race", "./internal/platform/idempotency", "./internal/platform/sharedread", "./internal/platform/valkeyview"},
		adoptiontest.RequiredTest{Package: "example.org/museum/internal/platform/idempotency", Test: "TestJSONReceipt"},
		adoptiontest.RequiredTest{Package: "example.org/museum/internal/platform/sharedread", Test: "TestTwoViewsOneSource"},
		adoptiontest.RequiredTest{Package: "example.org/museum/internal/platform/valkeyview", Test: "TestAttach"})
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{name: "display", pkg: "./display/cmd/cards", reqMods: []string{"github.com/jackc/pgx/v5"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/redis/go-redis/v9", "github.com/nats-io/nats.go", "github.com/riverqueue/river", "github.com/resend/resend-go/v4"}, forbidPkgs: []string{"example.org/museum/internal/platform/identity"}},
		{name: "cached", pkg: "./display/cmd/cached", reqMods: []string{"github.com/redis/go-redis/v9"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/nats-io/nats.go", "github.com/riverqueue/river", "github.com/resend/resend-go/v4"}, forbidPkgs: []string{"example.org/museum/internal/platform/identity"}},
		{name: "mail", pkg: "./cmd/mail", reqMods: []string{"github.com/riverqueue/river", "github.com/resend/resend-go/v4"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/redis/go-redis/v9", "github.com/nats-io/nats.go"}},
		{name: "editor", pkg: "./editor", reqMods: []string{"github.com/riverqueue/river"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/nats-io/nats.go", "github.com/resend/resend-go/v4", "github.com/redis/go-redis/v9"}, forbidPkgs: []string{"example.org/museum/internal/platform/worker", "example.org/museum/internal/platform/mail/worker"}},
		{name: "migrate", pkg: "./cmd/migrate", reqMods: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"}, forbidMods: []string{"github.com/nats-io/nats.go", "github.com/resend/resend-go/v4", "github.com/redis/go-redis/v9"}},
	})
	assertMigrationPlan(t, dir, bin+"/migrate", []string{"app", "worker"}, true)
	db := pgtest.StartFrom(t, dir)
	db.Provision(t, dir, "museum", "app,worker")
	admin, err := pgx.Connect(t.Context(), db.AdminDSN("museum"))
	check(t, err)
	defer func() { check(t, admin.Close(t.Context())) }()
	migration := func(want string, ok bool) {
		t.Helper()
		out, err := db.Migration(t, dir, "museum").CombinedOutput()
		if (err == nil) != ok || strings.TrimSpace(string(out)) != want {
			t.Fatalf("migration %v %s", err, out)
		}
	}
	migration("applied=0", true)
	_, err = admin.Exec(t.Context(), "GRANT UPDATE(title) ON app.titles TO museum_worker")
	check(t, err)
	migration(`migration_postconditions check=app.titles.app_privileges cause="expected true"`, false)
	_, err = admin.Exec(t.Context(), "REVOKE UPDATE(title) ON app.titles FROM museum_worker")
	check(t, err)
	migration("applied=0", true)
	db.ProvisionReader(t, "museum", "cards")
	m := startMuseum(t, dir, bin, db, admin)
	m.edit(t)
	m.display(t)
	m.cachedDisplay(t)
	m.notify(t)
}
