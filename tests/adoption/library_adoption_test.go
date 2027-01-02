//go:build integration

package adoption_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"
	"golang.org/x/mod/modfile"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

const standaloneProductApp = "services/standalone"

type pathRewrite struct {
	old string
	new string
}

type adoptedStandalone struct {
	name   string
	module string
	dir    string
	bin    string
	mod    *modfile.File
	tests  adoptiontest.GoTestResult
	deps   []string
	mods   []string
}

func TestStandaloneLibraryAdoptionModes(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)

	full := prepareAdoptedStandalone(t, root, "full", "example.org/acme-full", true)
	selected := prepareAdoptedStandalone(t, root, "selected", "example.org/acme-selected", false)

	assertStandaloneModules(t, full, selected)
	assertStandaloneExecutedTests(t, full, selected)
	assertStandaloneCommandDependencies(t, full, selected)

	for _, product := range []*adoptedStandalone{full, selected} {
		verifyStandaloneProcess(t, product)
	}
}

func copyBearerSources(t *testing.T, root, dir string) {
	t.Helper()
	adoptiontest.CopyTreeSkipTests(t, root+"/internal/platform/identity", dir+"/internal/platform/identity", map[string]bool{"browser": true, "identitytest": true, "testdata": true})
}

func copyInstrumentation(t *testing.T, root, dir string) {
	t.Helper()
	for _, pkg := range []string{"correlation", "otelmetric", "oteltest", "oteltrace", "otelviews"} {
		rel := filepath.Join("internal", "platform", "telemetry", pkg)
		check(t, os.CopyFS(filepath.Join(dir, rel), os.DirFS(filepath.Join(root, rel))))
	}
}

var selectedStandalonePlatform = []string{
	"internal/drain", "internal/httpassembly", "internal/runtimemetrics", "proc", "service",
}

var selectedStandaloneWebSkip = map[string]bool{
	"bearerapi": true, "bearerhttp": true, "browserapi": true, "httpclient": true, "managedhttp": true, "pgapi": true, "providerhttp": true,
}

func prepareAdoptedStandalone(t *testing.T, root, name, module string, wholeLibrary bool) *adoptedStandalone {
	t.Helper()
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	if wholeLibrary {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform"), os.DirFS(filepath.Join(root, "internal", "platform"))))
	} else {
		copyInstrumentation(t, root, dir)
		for _, pkg := range selectedStandalonePlatform {
			check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
		}
		adoptiontest.CopyTreeSkip(t, filepath.Join(root, "internal", "platform", "web"), filepath.Join(dir, "internal", "platform", "web"), selectedStandaloneWebSkip)
	}

	serviceDir := filepath.Join(dir, standaloneProductApp)
	check(t, os.CopyFS(serviceDir, os.DirFS(filepath.Join(root, "examples", "http"))))

	rewriteProductModule(t, dir, module, pathRewrite{old: "examples/http/", new: standaloneProductApp + "/"})
	regenerateOpenAPI(t, root, serviceDir)
	assertNoTemplateReferences(t, dir)

	run(t, dir, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "verify")

	var mod *modfile.File
	if wholeLibrary {
		mod = adoptiontest.Product(t, dir)
	} else {
		mod = adoptiontest.Product(t, dir,
			"github.com/aws/",
			"go.opentelemetry.io/otel/exporters/otlp/",
			"github.com/jackc/pgx/v5",
			"github.com/pressly/goose/v3",
			"github.com/riverqueue/",
			"github.com/nats-io/",
			"github.com/redis/go-redis/v9",
			"github.com/resend/resend-go/v4",
			"github.com/stripe/stripe-go/",
			"github.com/svix/svix-webhooks",
			"github.com/wneessen/go-mail",
			"golang.org/x/oauth2",
		)
	}

	required := []adoptiontest.RequiredTest{
		{Package: module + "/internal/platform/service/endpoint", Test: "TestTarget"},
		{Package: module + "/internal/platform/internal/drain", Test: "TestTimeoutPreservesSpecificCause"},
		{Package: module + "/internal/platform/proc", Test: "TestDrainPreservesFirstFailureAndLaterTimeout"},
		{Package: module + "/internal/platform/service/regfile", Test: "TestReadAcceptsRegularFilesAndSymlinks"},
		{Package: module + "/internal/platform/service", Test: "TestServerConfig"},
		{Package: module + "/internal/platform/telemetry/correlation", Test: "TestLoggerRedactsSecretsAndCorrelatesContext"},
		{Package: module + "/internal/platform/service", Test: "TestLoadStrictnessPointersMapsAndSideEffectFree"},
		{Package: module + "/internal/platform/telemetry/correlation", Test: "TestParseTraceparentMatchesOTelExtractor"},
		{Package: module + "/internal/platform/service/tlsroots", Test: "TestLoadFileRejectsPartiallyDamagedBundle"},
		{Package: module + "/internal/platform/web", Test: "TestDecodeRejectsUnsupportedRepresentation"},
		{Package: module + "/internal/platform/web", Test: "TestLocalServer"},
		{Package: module + "/internal/platform/web/webtest", Test: "TestLoseReply"},
		{Package: module + "/" + standaloneProductApp + "/cmd/api", Test: "TestShipping"},
	}
	if wholeLibrary {
		required = append(required,
			adoptiontest.RequiredTest{Package: module + "/internal/platform/rpc/delegation", Test: "TestNewServerAndExchangerValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/files/filecleanup", Test: "TestOpenValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/files/fileflow", Test: "TestUploadDecision"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/web/httpclient", Test: "TestRequestDestination"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/web/providerhttp", Test: "TestReadCompleteResponse"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/idempotency/command", Test: "TestExplicitRenameWithoutPool"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/idempotency/command", Test: "TestJSONCreateReplayAndGetWithoutPool"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/idempotency/httpcommand", Test: "TestKey"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/identity", Test: "TestVerifiedSubjectBindsOnlySignedAccess"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/identity/bearer", Test: "TestBearerRejectsInvalidCredentialsBeforeOperation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/messaging/inbox", Test: "TestSubscriberUsesValidatedConsumerInfo"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/messaging/jetstream", Test: "TestBindValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/messaging/event", Test: "TestEvent"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/messaging/outbox/relay", Test: "TestRelayRefusesUnconfirmedOrUnauthorizedPublication"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/jobs", Test: "TestServeRejectsInvalidConfigAndNilHooks"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/jobs/producer", Test: "TestEstimateApprovalAndCurrentWithoutPool"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/jobs/producer", Test: "TestEstimateReviseAndRevokeWithoutPool"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/mail/resend", Test: "TestConfigValidationAndRedaction"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/mail/smtp", Test: "TestConfigValidationAndRedaction"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/mail/mailworker", Test: "TestWorkerValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/messaging/outbox", Test: "TestPublication"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/pagination", Test: "TestContinuation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/postgres", Test: "TestCommitOutcome"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/cache/redis", Test: "TestNewClientRejectsInvalidConfig"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/telemetry", Test: "TestConfigValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/worker", Test: "TestRunLifecycleAndDrainTimeoutLeakGuard"},
		)
	}

	testResult := adoptiontest.RunGoTestResult(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."}, required...)

	bin := filepath.Join(binDir, "standalone-"+name)
	run(t, dir, "go", "build", "-mod=readonly", "-o", bin, "./"+standaloneProductApp+"/cmd/api")
	deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./"+standaloneProductApp+"/cmd/api")))
	mods := adoptiontest.Binary(t, bin)

	return &adoptedStandalone{
		name:   name,
		module: module,
		dir:    dir,
		bin:    bin,
		mod:    mod,
		tests:  testResult,
		deps:   deps,
		mods:   mods,
	}
}

func assertStandaloneModules(t *testing.T, full, selected *adoptedStandalone) {
	t.Helper()
	if full.mod.Module.Mod.Path != full.module || selected.mod.Module.Mod.Path != selected.module {
		t.Fatalf("unexpected module paths full=%q selected=%q", full.mod.Module.Mod.Path, selected.mod.Module.Mod.Path)
	}
	fullRequires := make(map[string]bool, len(full.mod.Require))
	for _, req := range full.mod.Require {
		fullRequires[req.Mod.Path] = true
	}
	selectedRequires := make(map[string]bool, len(selected.mod.Require))
	for _, req := range selected.mod.Require {
		selectedRequires[req.Mod.Path] = true
	}
	for _, extra := range []string{
		"github.com/aws/aws-sdk-go-v2/service/s3",
		"github.com/jackc/pgx/v5",
		"github.com/riverqueue/river",
		"github.com/nats-io/nats.go",
		"github.com/redis/go-redis/v9",
		"github.com/resend/resend-go/v4",
		"github.com/stripe/stripe-go/v87",
		"github.com/svix/svix-webhooks",
		"github.com/wneessen/go-mail",
		"golang.org/x/oauth2",
	} {
		if !fullRequires[extra] {
			t.Fatalf("whole-library go.mod missing expected retained module %s", extra)
		}
		if selectedRequires[extra] {
			t.Fatalf("selected-packages go.mod unexpectedly retained module %s", extra)
		}
	}
}

func assertStandaloneExecutedTests(t *testing.T, full, selected *adoptedStandalone) {
	t.Helper()
	for _, product := range []*adoptedStandalone{full, selected} {
		wantPkgs := packagesWithTestsInModule(t, product.dir)
		if !slices.Equal(product.tests.Packages, wantPkgs) {
			t.Fatalf("%s executed packages = %v, want all test packages %v", product.name, product.tests.Packages, wantPkgs)
		}
	}

	shared := func(rel string) bool {
		if strings.HasPrefix(rel, "internal/platform/telemetry/") || strings.HasPrefix(rel, standaloneProductApp+"/") {
			return true
		}
		if rel == "internal/platform/web" || rel == "internal/platform/web/httpapi" || rel == "internal/platform/web/webtest" {
			return true
		}
		for _, pkg := range selectedStandalonePlatform {
			prefix := "internal/platform/" + pkg
			if rel == prefix || strings.HasPrefix(rel, prefix+"/") {
				return true
			}
		}
		return false
	}
	fullTests := make(map[adoptiontest.RequiredTest]bool)
	for _, test := range full.tests.Tests {
		test.Package = strings.TrimPrefix(test.Package, full.module+"/")
		if shared(test.Package) {
			fullTests[test] = true
		}
	}
	for _, test := range selected.tests.Tests {
		test.Package = strings.TrimPrefix(test.Package, selected.module+"/")
		if !shared(test.Package) {
			t.Fatalf("selected product executed unexpected package %s", test.Package)
		}
		if !fullTests[test] {
			t.Fatalf("full product missed test executed in selected product: %s.%s", test.Package, test.Test)
		}
		delete(fullTests, test)
	}
	for missing := range fullTests {
		t.Errorf("selected product missed test executed in full product: %s.%s", missing.Package, missing.Test)
	}
	if len(full.tests.Packages) <= len(selected.tests.Packages) {
		t.Fatalf("expected full product to execute extra platform packages beyond selected (%d vs %d)", len(full.tests.Packages), len(selected.tests.Packages))
	}
	t.Logf("full executed %d packages (%d tests/subtests); selected executed %d packages (%d tests/subtests)",
		len(full.tests.Packages), len(full.tests.Tests), len(selected.tests.Packages), len(selected.tests.Tests))
}

func assertStandaloneCommandDependencies(t *testing.T, full, selected *adoptedStandalone) {
	t.Helper()
	forbiddenModules := []string{
		"github.com/aws/",
		"go.opentelemetry.io/otel/exporters/otlp/",
		"go.opentelemetry.io/otel/sdk/metric",
		"example.com/backend",
		"example.com/backend/",
		"github.com/jackc/pgx/v5",
		"github.com/pressly/goose/v3",
		"github.com/riverqueue/",
		"github.com/nats-io/",
		"github.com/redis/go-redis/v9",
		"github.com/resend/resend-go/v4",
		"github.com/stripe/stripe-go/",
		"github.com/svix/svix-webhooks",
		"github.com/wneessen/go-mail",
		"golang.org/x/oauth2",
	}
	unusedPlatform := []string{
		"internal/platform/rpc/delegation",
		"internal/platform/messaging/event",
		"internal/platform/files/filecleanup",
		"internal/platform/files/fileflow",
		"internal/platform/web/httpclient",
		"internal/platform/idempotency",
		"internal/platform/identity",
		"internal/platform/messaging/inbox",
		"internal/platform/messaging/jetstream",
		"internal/platform/jobs",
		"internal/platform/mail",
		"internal/platform/messaging/outbox",
		"internal/platform/pagination",
		"internal/platform/rpc/peer",
		"internal/platform/postgres",
		"internal/platform/web/providerhttp",
		"internal/platform/cache/redis",
		"internal/platform/files/s3store",
		"internal/platform/web/webtest",
		"internal/platform/webhook",
		"internal/platform/worker",
		"internal/platform/worker/workerhttp",
	}

	clientDeps := adoptiontest.Paths(strings.Fields(run(t, full.dir, "go", "list", "-mod=readonly", "-deps", "./internal/platform/web/httpclient")))
	clientDeps.Reject(t, forbiddenModules...)
	clientDeps.Reject(t, "go.opentelemetry.io/otel", "go.opentelemetry.io/otel/")
	for _, product := range []*adoptedStandalone{full, selected} {
		deps := adoptiontest.Paths(product.deps)
		mods := adoptiontest.Paths(product.mods)
		deps.Reject(t, forbiddenModules...)
		deps.Reject(t, "testing", product.module+"/internal/platform/telemetry")
		mods.Reject(t, forbiddenModules...)
		if !deps.Has(product.module + "/internal/platform/web/httpapi") {
			t.Fatalf("%s Standalone does not use the product's HTTP runner", product.name)
		}
		for _, unused := range unusedPlatform {
			p := product.module + "/" + unused
			deps.Reject(t, p, p+"/")
		}
	}

	fullDeps := normalizePaths(full.deps, full.module)
	selectedDeps := normalizePaths(selected.deps, selected.module)
	if !slices.Equal(fullDeps, selectedDeps) {
		t.Fatalf("standalone command go list -deps diverged between full and selected")
	}
	fullMods := normalizeBinaryModules(full.mods, full.module)
	selectedMods := normalizeBinaryModules(selected.mods, selected.module)
	if !slices.Equal(fullMods, selectedMods) {
		t.Fatalf("standalone binary modules diverged between full and selected")
	}
}

func verifyStandaloneProcess(t *testing.T, product *adoptedStandalone) {
	t.Helper()
	missingCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	missingCmd := exec.CommandContext(missingCtx, product.bin, "-f", "missing.yaml")
	missingCmd.Dir = product.dir
	missingCmd.Env = strippedStandaloneEnv(t)
	out, err := missingCmd.CombinedOutput()
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if missingCtx.Err() != nil || !ok || exitErr.ExitCode() != 1 || string(out) != "shipping configuration_invalid component=config reason=unreadable\n" {
		t.Fatalf("%s with missing configuration got err=%v out=%q, want startup failure", product.name, err, out)
	}

	addr := freeLoopbackAddr(t)
	cfgRel := filepath.Join(standaloneProductApp, "cmd", "api", "local.yaml")
	write(t, filepath.Join(product.dir, cfgRel), marshalLocalYAML(t, addr))

	proc := startHostProc(t, hostProcConfig{
		dir:      product.dir,
		env:      strippedStandaloneEnv(t),
		readyURL: "http://" + addr,
	}, product.bin)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/v1/shipping", strings.NewReader(`{"grams":1001}`))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	res := probe.Send(req, 8192)
	var quote struct {
		Cents int64 `json:"cents"`
	}
	if res.Err != nil || res.Status != http.StatusOK || json.Unmarshal(res.Body, &quote) != nil || quote.Cents != 600 {
		t.Fatalf("POST /v1/shipping = status=%d body=%s err=%v, want 200 cents=600", res.Status, res.Body, res.Err)
	}

	stopHostProc(t, proc, product.name+"-standalone")
}

func rewriteProductModule(t *testing.T, dir, module string, moves ...pathRewrite) {
	t.Helper()
	run(t, dir, "go", "mod", "edit", "-module="+module)
	replacements := make([]string, 0, 2*len(moves)+2)
	for _, move := range moves {
		replacements = append(replacements, move.old, move.new)
	}
	replacements = append(replacements, "example.com/backend", module)
	paths := strings.NewReplacer(replacements...)
	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || entry.Name() == "go.mod" || entry.Name() == "go.sum" {
			return err
		}
		src := string(read(t, path))
		updated := paths.Replace(src)
		if entry.Name() == "oapi-codegen.yaml" {
			template, err := filepath.Rel(filepath.Dir(path), filepath.Join(dir, "dev", "generate", "bearer.tmpl"))
			check(t, err)
			updated = strings.ReplaceAll(updated, "../"+filepath.ToSlash(template), filepath.ToSlash(template))
		}
		if updated != src {
			write(t, path, []byte(updated))
		}
		return nil
	}))
}

func assertNoTemplateReferences(t *testing.T, dir string) {
	t.Helper()
	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		name := entry.Name()
		if name != "go.mod" && !strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, ".api") &&
			!strings.HasSuffix(name, ".proto") && !strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml") {
			return nil
		}
		raw := string(read(t, path))
		for _, bad := range []string{"example.com/backend", "tests/fixtures/", "dev/checkboundaries", "dev/check_boundaries"} {
			if strings.Contains(raw, bad) {
				t.Fatalf("adopted product file %s retained template reference %q", path, bad)
			}
		}
		return nil
	}))
}

func packagesWithTestsInModule(t *testing.T, dir string) []string {
	t.Helper()
	pkgs := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-f", "{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}", "./..."))
	slices.Sort(pkgs)
	return pkgs
}

func normalizePaths(paths []string, module string) []string {
	out := make([]string, len(paths))
	for i, p := range paths {
		out[i] = strings.ReplaceAll(p, module, "<product>")
	}
	slices.Sort(out)
	return out
}

func normalizeBinaryModules(mods []string, module string) []string {
	out := slices.DeleteFunc(slices.Clone(mods), func(m string) bool {
		return m == module
	})
	slices.Sort(out)
	return out
}

func marshalLocalYAML(t *testing.T, listenOn string) []byte {
	t.Helper()
	raw, err := yaml.Marshal(struct {
		Profile       string `yaml:"Profile"`
		ListenOn      string `yaml:"ListenOn"`
		TimeoutMillis int64  `yaml:"TimeoutMillis"`
		MaxConcurrent int    `yaml:"MaxConcurrent"`
		MaxBytes      int64  `yaml:"MaxBytes"`
	}{
		Profile:       "local",
		ListenOn:      listenOn,
		TimeoutMillis: 1000,
		MaxConcurrent: 32,
		MaxBytes:      4096,
	})
	check(t, err)
	return raw
}

func strippedStandaloneEnv(t *testing.T) []string {
	t.Helper()
	home := t.TempDir()
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"TMPDIR=" + home,
	}
}
