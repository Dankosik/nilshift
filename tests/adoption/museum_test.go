//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"testing"
)

func copyMuseum(t *testing.T, services ...string) string {
	t.Helper()
	_, dir := prepareProduct(t, productSpec{
		module: "example.org/museum",
		files:  []string{"deploy/postgres.sql", "deploy/reader.sql", "deploy/valkey.conf", "dev/generate/bearer.tmpl", "dev/generate/main.go"},
		src:    "testdata/museum",
		beforeRewrite: func(root, dir string) {
			write(t, dir+"/editor/api/oapi-codegen.yaml", read(t, root+"/dev/generate/bearer.yaml"))
		},
		afterRewrite: func(root, dir string) {
			t.Setenv("PATH", filepath.Join(root, ".tools", "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
			for _, service := range services {
				run(t, dir, "go", "run", "./dev/generate", "generate", "http", service+"/api")
				run(t, dir, "go", "run", "./dev/generate", "check", "http", service+"/api")
			}
		},
	})
	return dir
}

func TestMuseumAdoption(t *testing.T) {
	dir, bin := copyMuseum(t, "editor", "display"), t.TempDir()
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{name: "display", pkg: "./display/cmd/cards", reqMods: []string{"github.com/jackc/pgx/v5"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/redis/go-redis/v9", "github.com/nats-io/nats.go", "github.com/riverqueue/river", "github.com/resend/resend-go/v4"}, forbidPkgs: []string{"example.org/museum/internal/platform/identity"}},
		{name: "cached", pkg: "./display/cmd/cached", reqMods: []string{"github.com/redis/go-redis/v9"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/nats-io/nats.go", "github.com/riverqueue/river", "github.com/resend/resend-go/v4"}, forbidPkgs: []string{"example.org/museum/internal/platform/identity"}},
		{name: "mail", pkg: "./cmd/mail", reqMods: []string{"github.com/riverqueue/river", "github.com/resend/resend-go/v4"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/redis/go-redis/v9", "github.com/nats-io/nats.go"}},
		{name: "editor", pkg: "./editor", reqMods: []string{"github.com/riverqueue/river"}, forbidMods: []string{"github.com/pressly/goose/v3", "github.com/nats-io/nats.go", "github.com/resend/resend-go/v4", "github.com/redis/go-redis/v9"}, forbidPkgs: []string{"example.org/museum/internal/platform/worker", "example.org/museum/internal/platform/mail/mailworker"}},
		{name: "migrate", pkg: "./cmd/migrate", reqMods: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"}, forbidMods: []string{"github.com/nats-io/nats.go", "github.com/resend/resend-go/v4", "github.com/redis/go-redis/v9"}},
	})
	assertMigrationPlan(t, dir, bin+"/migrate", []string{"app", "worker"}, true)
	m := prepareMuseum(t, dir, bin)
	m.migrate(t, dir, "applied=0")
	m.exec(t, "GRANT UPDATE(title) ON app.titles TO museum_worker")
	m.migrate(t, dir, `migration_postconditions check=app.titles.app_privileges cause="expected true"`)
	m.exec(t, "REVOKE UPDATE(title) ON app.titles FROM museum_worker")
	m.migrate(t, dir, "applied=0")
	m.db.ProvisionReader(t, "museum", "cards")
	m.startEditors(t)
	m.edit(t)
	m.display(t)
	m.cachedDisplay(t)
	m.notify(t)
}
