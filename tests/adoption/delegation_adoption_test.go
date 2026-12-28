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

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "dev/generate/bearer.tmpl", "internal/platform/mail/mail.go"} {
		write(t, dir+"/"+file, read(t, root+"/"+file))
	}
	for _, pkg := range []string{
		"endpoint", "regfile", "service", "secretfile", "tlsroots", "web", "peer", "postgres", "proc", "idempotency", "httpclient", "identity/bearer", "delegation", "delegatedrpc",
		"telemetry", "mail/resend", "mail/internal/reason", "internal/httpassembly", "internal/trustassembly", "managedhttp", "bearerhttp", "peerapi", "peerclient", "pgpeer", "pgrpc",
	} {
		check(t, os.CopyFS(dir+"/internal/platform/"+pkg, os.DirFS(root+"/internal/platform/"+pkg)))
	}
	for _, tree := range []string{
		"invitations/api",
		"invitations/notice",
		"invitations/internal/access",
		"invitations/internal/svc",
		"invitations/migrations",
		"invitations/rpc",
		"booking/api",
		"booking/internal/access",
		"booking/internal/svc",
		"booking/schema/migrations",
		"booking/rpc",
	} {
		check(t, os.CopyFS(dir+"/services/"+tree, os.DirFS(root+"/examples/"+tree)))
	}
	rewriteProduct(t, dir, pathRewrite{old: "example.com/backend/examples/", new: "example.org/acme/services/"})
	for _, service := range []string{"invitations", "booking"} {
		serviceDir := filepath.Join(dir, "services", service)
		regenerateOpenAPI(t, root, serviceDir)
		regenerateProto(t, filepath.Join(serviceDir, "rpc"), "api/proto", "gen")
	}
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "mod", "tidy")

	adoptiontest.Product(t, dir, "github.com/riverqueue/", "github.com/nats-io/")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/invitations/rpc", Test: "TestHandlerAndPortalValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/invitations/rpc", Test: "TestHandlerAndPortalValidation/portal_create_and_get_roundtrip"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/booking/rpc", Test: "TestBookingRPCValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/booking/rpc/portal", Test: "TestBookingPortalValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/delegation", Test: "TestNewServerAndExchangerValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/delegation", Test: "TestDelegationEndToEndOverMTLS"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/delegation/unary", Test: "TestPortalCommand"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/peer", Test: "TestServerDrainPreservesInFlightAndRefusesNew"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/peer/rpcclient", Test: "TestClientExpiredStageBeforeDispatch"},
	)

	run(t, dir, "go", "build", "-mod=readonly", "./...")
	dependencies := func(packages ...string) adoptiontest.Paths {
		t.Helper()
		args := append([]string{"list", "-mod=readonly", "-deps"}, packages...)
		return adoptiontest.Paths(strings.Fields(run(t, dir, "go", args...)))
	}
	const platform = "example.org/acme/internal/platform/"
	const browser = platform + "identity/browser"
	dependencies("./internal/platform/delegation/unary").Reject(t,
		platform+"delegation/portal", platform+"bearerhttp", platform+"managedhttp", platform+"telemetry", "go.opentelemetry.io/otel/exporters/")
	dependencies("./internal/platform/peer/rpcclient").Reject(t,
		"github.com/zeromicro/go-zero", "github.com/zeromicro/go-zero/", "k8s.io/", "go.etcd.io/etcd/")
	dependencies("./internal/platform/identity/bearer").Reject(t,
		browser, browser+"/", platform+"delegation", platform+"delegation/", platform+"peer", platform+"peer/")
	dependencies("./internal/platform/peer", "./internal/platform/delegation", "./services/invitations/rpc/...", "./services/booking/rpc/...").Reject(t,
		platform+"mail/resend",
		"github.com/zeromicro/go-zero", "github.com/zeromicro/go-zero/", "k8s.io/client-go", "k8s.io/client-go/",
		"k8s.io/api/", "k8s.io/apimachinery/", "go.etcd.io/etcd/", browser, browser+"/", "github.com/riverqueue/",
		"github.com/nats-io/", "github.com/pressly/goose/", "example.org/acme/tests/fixtures", "example.org/acme/tests/fixtures/")
	const booking = "example.org/acme/services/booking/"
	dependencies("./services/booking/rpc").Reject(t, booking+"internal/api", booking+"internal/api/", booking+"rpc/portal", booking+"rpc/portal/")
}
