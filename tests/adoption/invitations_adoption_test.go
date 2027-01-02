//go:build integration

package adoption_test

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"

	"example.com/backend/tests/fixtures/adoptiontest"
)

const productService = "services/invitations"

func adoptInvitations(t *testing.T, profile string) *invitations {
	t.Helper()
	l := newLab(t)
	l.prepareCase(t)
	l.copyInvitations(t, profile)

	dir := l.checkout
	service := filepath.Join(dir, productService)
	invitationBindings(t, l.root, dir, productService)
	if profile == "jobs" {
		regenerateOpenAPI(t, l.root, filepath.Join(service, "jobs"))
	}
	if profile == "events" {
		regenerateProto(t, filepath.Join(service, "events"), "api/events", "internal/gen")
	}
	run(t, dir, "go", "mod", "tidy")
	assertNoTemplateReferences(t, dir)
	mod := adoptiontest.Product(t, dir)
	hasRiver := slices.ContainsFunc(mod.Require, func(req *modfile.Require) bool {
		return strings.HasPrefix(req.Mod.Path, "github.com/riverqueue/")
	})
	if hasRiver != (profile != "") {
		t.Fatal("unexpected independent product dependencies")
	}
	run(t, dir, "go", "mod", "verify")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-count=1", "./" + productService + "/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + productService + "/internal/handler", Test: "TestInvitations"},
	)

	commands := "./" + filepath.Join(productService, profile, "cmd")
	deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", commands+"/api")))
	const platform = "example.org/acme/internal/platform/"
	switch profile {
	case "":
		deps.Reject(t,
			platform+"jobs", platform+"jobs/",
			platform+"mail", platform+"mail/",
			platform+"worker", platform+"worker/",
		)
	default:
		if !deps.Has(platform + "jobs/producer") {
			t.Fatalf("%s API missing jobs/producer dependency", profile)
		}
		deps.Reject(t,
			platform+"jobs", platform+"jobs/jobsmigrate",
			platform+"worker", platform+"worker/",
			platform+"mail/mailworker", platform+"mail/mailtemplate", platform+"mail/mailmigrate",
			platform+"mail/resend", platform+"mail/resendworker", platform+"mail/resenddelivery", platform+"mail/resendremote",
			platform+"mail/smtp", platform+"mail/smtpworker",
		)
		if profile == "jobs" && !deps.Has(platform+"mail/mailenqueue") {
			t.Fatal("jobs API missing mail/mailenqueue dependency")
		}
		if profile == "events" {
			deps.Reject(t, platform+"mail", platform+"mail/")
		}
	}
	deps.Reject(t, platform+"rpc/delegation", platform+"rpc/delegation/", platform+"rpc/peer", platform+"rpc/peer/")
	for _, binary := range []string{"api", "migrate"} {
		path := l.scratch + "/" + binary
		l.compile(t, dir, path, "build", commands+"/"+binary)
		info := adoptiontest.Binary(t, path)
		if info.Has("github.com/riverqueue/") != (profile != "") ||
			info.Has("github.com/nats-io/") ||
			(binary == "migrate" && info.Has("golang.org/x/oauth2")) ||
			info.Has("github.com/pressly/goose/v3") != (binary == "migrate") {
			t.Fatalf("unexpected runtime dependencies for %s", binary)
		}
	}
	i := &invitations{lab: l}
	i.prepareInvitations(t)
	return i
}

func invitationPlatform() []string {
	return []string{
		"service", "telemetry",
		"proc", "postgres", "idempotency",
		"internal/bearerassembly", "internal/httpassembly", "internal/pgrun", "internal/trustassembly", "rpc/peer",
		"internal/drain", "internal/httpscheck", "internal/tablecheck", "internal/runtimemetrics",
	}
}

func (l *lab) copyInvitations(t *testing.T, profile string) {
	t.Helper()
	copyInvitationProfile(t, l.root, l.checkout, profile)
}

func copyInvitationProfile(t *testing.T, root, dst, profile string) {
	t.Helper()
	platform := invitationPlatform()
	product := []string{"api", "cmd", "internal", "notice", "migrations"}
	files := []string{"migrations.go", "verify.sql"}
	switch profile {
	case "jobs":
		product = append(product, "jobs/api", "jobs/cmd", "jobs/intent", "jobs/internal", "jobs/mailapi",
			"jobs/migrations", "jobs/prepare", "jobs/producer")
		files = append(files, "jobs/migrations.go", "jobs/verify.sql")
		platform = append(platform, "jobs", "mail", "worker")
	case "events":
		product = append(product, "events/cmd/api", "events/cmd/migrate", "events/api", "events/contract", "events/producer", "events/migrations")
		platform = append(platform, "messaging/event", "messaging/outbox", "jobs/enqueue", "jobs/producer", "jobs/jobsmigrate", "jobs/privileges")
		files = append(files, "events/buf.gen.yaml", "events/migrations.go", "events/verify.sql")
	}
	copyInvitationSources(t, root, dst, platform, product, files)
}

func copyInvitationSources(t *testing.T, root, dst string, platform, product, files []string) {
	t.Helper()
	const source = "tests/integration/invitations"
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", "dev/generate/bearer.tmpl"} {
		write(t, filepath.Join(dst, file), read(t, filepath.Join(root, file)))
	}
	for _, file := range files {
		write(t, filepath.Join(dst, productService, file), read(t, filepath.Join(root, source, file)))
	}
	copyBearerSources(t, root, dst)
	adoptiontest.CopyTreeSkipTests(t, root+"/internal/platform/web", dst+"/internal/platform/web", map[string]bool{"browserapi": true, "testdata": true})
	hasRPCClient := slices.Contains(platform, "rpc/peerclient")
	hasOutboxRelay := slices.Contains(platform, "messaging/outbox/relay")
	for _, dir := range platform {
		if dir == "messaging/outbox/relay" && slices.Contains(platform, "messaging/outbox") {
			continue
		}
		skip := map[string]bool{"testdata": true}
		if dir == "messaging/outbox" && !hasOutboxRelay {
			skip["relay"] = true
		}
		if dir == "mail" {
			skip["resenddelivery"] = true
			if !hasRPCClient {
				skip["resendremote"] = true
			}
		}
		adoptiontest.CopyTreeSkipTests(t, root+"/internal/platform/"+dir, dst+"/internal/platform/"+dir, skip)
	}
	for _, dir := range product {
		check(t, os.CopyFS(filepath.Join(dst, productService, dir), os.DirFS(filepath.Join(root, source, dir))))
	}
	rewriteProduct(t, dst, pathRewrite{old: source, new: productService})
}

func invitationBindings(t *testing.T, root, productDir, serviceRel string) {
	t.Helper()
	service := filepath.Join(productDir, serviceRel)
	write(t, filepath.Join(service, "internal", "svc", "email.go"), []byte(`package svc

import "strings"

func CanInviteEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	return ok && local != "" && strings.ToLower(domain) == "example.test" &&
		(!strings.Contains(local, "+") || strings.HasSuffix(local, "+invite"))
}
`))
	specFile := filepath.Join(service, "api", "openapi.yaml")
	const emailField = "        email:\n          type: string\n          format: email\n          x-go-type: '*string'"
	original := read(t, specFile)
	if bytes.Count(original, []byte(emailField)) != 1 {
		t.Fatal("expected one email field in the Invitations OpenAPI request")
	}
	updated := bytes.Replace(original, []byte(emailField), []byte(emailField+"\n        source:\n          type: string"), 1)
	write(t, specFile, updated)
	regenerateOpenAPI(t, root, service)
}

func oapiCodegenBin(root string) string {
	pinned := filepath.Join(root, ".tools", "bin", "oapi-codegen")
	if info, err := os.Stat(pinned); err == nil && !info.IsDir() {
		return pinned
	}
	return "oapi-codegen"
}
