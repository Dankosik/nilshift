//go:build integration

package adoption_test

import (
	"path/filepath"
	"slices"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestPaymentsStandaloneAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir, bin := t.TempDir(), t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{
		"messaging/event", "idempotency", "jobs", "internal/httpassembly", "internal/pgrun", "proc",
		"payments/paymentstate", "payments/payworker", "payments/payenqueue", "payments/paymentschema", "postgres", "service",
		"telemetry", "webhook/ingest/schema", "worker",
		"internal/drain", "internal/httpscheck", "internal/tablecheck", "internal/runtimemetrics",
	} {
		path := filepath.Join("internal", "platform", pkg)
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, path), filepath.Join(dir, path), nil)
	}
	adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", "messaging", "outbox"), filepath.Join(dir, "internal", "platform", "messaging", "outbox"), map[string]bool{
		"outboxjob": true, "relay": true,
	})
	adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", "web"), filepath.Join(dir, "internal", "platform", "web"), map[string]bool{
		"bearerapi": true, "bearerhttp": true, "browserapi": true,
	})
	const app = "services/payments"
	const source = "tests/integration/payments"
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, source), filepath.Join(dir, app), map[string]bool{"events": true, "integration": true, "stripe": true})
	rewriteProduct(t, dir, pathRewrite{old: source, new: app})
	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/nats-io/", "golang.org/x/oauth2")
	assertNoTemplateReferences(t, dir)
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./services/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/internal/app", Test: "TestMountedPaymentValidationGuards"})
	const platform = "example.org/acme/internal/platform/"
	withoutBroker := []string{"github.com/nats-io/", "github.com/stripe/stripe-go/"}
	withoutMigration := slices.Concat(withoutBroker, []string{"github.com/pressly/goose/v3"})
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{name: "api", pkg: "./services/payments/cmd/api", forbidMods: withoutMigration, forbidPkgs: []string{platform + "payments/payworker", platform + "jobs/jobsmigrate"}, forbidExactPkgs: []string{platform + "jobs"}},
		{name: "worker", pkg: "./services/payments/cmd/worker", forbidMods: withoutMigration},
		{name: "migrate", pkg: "./services/payments/cmd/migrate", reqMods: []string{"github.com/pressly/goose/v3"}, forbidMods: withoutBroker, forbidPkgs: []string{platform + "web"}},
	})
	assertMigrationPlan(t, filepath.Join(dir, app), filepath.Join(bin, "migrate"), []string{"app", "worker"}, true)
}
