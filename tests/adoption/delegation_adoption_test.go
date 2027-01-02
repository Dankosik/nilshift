//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestDelegationAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "dev/generate/bearer.tmpl"} {
		write(t, dir+"/"+file, read(t, root+"/"+file))
	}
	for _, pkg := range []string{
		"service", "rpc", "postgres", "proc", "idempotency",
		"telemetry", "internal/httpassembly", "internal/pgrun", "internal/trustassembly",
		"internal/bearerassembly", "internal/drain", "internal/httpscheck", "internal/tablecheck", "internal/runtimemetrics",
	} {
		check(t, os.CopyFS(dir+"/internal/platform/"+pkg, os.DirFS(root+"/internal/platform/"+pkg)))
	}
	adoptiontest.CopyTreeSkip(t, root+"/internal/platform/web", dir+"/internal/platform/web", map[string]bool{"browserapi": true})
	adoptiontest.CopyTreeSkip(t, root+"/internal/platform/identity", dir+"/internal/platform/identity", map[string]bool{"browser": true, "identitytest": true})
	for _, tree := range []string{
		"booking/api",
		"booking/internal/access",
		"booking/internal/svc",
		"booking/schema/migrations",
		"booking/rpc",
	} {
		check(t, os.CopyFS(dir+"/services/"+tree, os.DirFS(root+"/tests/integration/"+tree)))
	}
	rewriteProduct(t, dir, pathRewrite{old: "example.com/backend/tests/integration/", new: "example.org/acme/services/"})
	serviceDir := filepath.Join(dir, "services", "booking")
	regenerateOpenAPI(t, root, serviceDir)
	regenerateProto(t, filepath.Join(serviceDir, "rpc"), "api/proto", "gen")
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "mod", "tidy")

	adoptiontest.Product(t, dir, "github.com/riverqueue/", "github.com/nats-io/")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./internal/platform/rpc/delegation/...", "./internal/platform/rpc/peer/...", "./services/booking/rpc/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/booking/rpc", Test: "TestBookingRPCValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/delegation/unary", Test: "TestReplyValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/delegation/unary", Test: "TestRefusalsBeforeClient"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/delegation/unary", Test: "TestWriteRPCProblems"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/delegation", Test: "TestNewServerAndExchangerValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/delegation", Test: "TestDelegationEndToEndOverMTLS"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/delegation", Test: "TestDelegationOnHost"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/delegation/unary", Test: "TestPortalCommand"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/peer", Test: "TestServerDrainPreservesInFlightAndRefusesNew"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/rpc/peer/rpcclient", Test: "TestClientExpiredStageBeforeDispatch"},
	)

	run(t, dir, "go", "build", "-mod=readonly", "./...")
	dependencies := func(packages ...string) adoptiontest.Paths {
		t.Helper()
		args := append([]string{"list", "-mod=readonly", "-deps"}, packages...)
		return adoptiontest.Paths(strings.Fields(run(t, dir, "go", args...)))
	}
	const platform = "example.org/acme/internal/platform/"
	const browser = platform + "identity/browser"
	dependencies("./internal/platform/rpc/delegation/unary").Reject(t,
		platform+"rpc/delegation/portal", platform+"web/bearerhttp", platform+"web/managedhttp", platform+"telemetry", "go.opentelemetry.io/otel/exporters/")
	dependencies("./internal/platform/identity/bearer").Reject(t,
		browser, browser+"/", platform+"rpc/delegation", platform+"rpc/delegation/", platform+"rpc/peer", platform+"rpc/peer/")
	dependencies("./internal/platform/rpc/peer", "./internal/platform/rpc/delegation", "./services/booking/rpc/...").Reject(t,
		browser, browser+"/", "github.com/riverqueue/",
		"github.com/nats-io/", "github.com/pressly/goose/", "example.org/acme/tests/fixtures", "example.org/acme/tests/fixtures/")
	const booking = "example.org/acme/services/booking/"
	dependencies("./services/booking/rpc").Reject(t, booking+"internal/api", booking+"internal/api/", booking+"rpc/portal", booking+"rpc/portal/",
		platform+"identity/bearer", platform+"web", "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp")
}
