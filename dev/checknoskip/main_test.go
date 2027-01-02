package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"example.com/backend/dev/checknoskip/testevents"
)

func TestParseCLI(t *testing.T) {
	opts, err := parseCLI([]string{"--", "go", "test", "-race", "./..."})
	if err != nil || opts.dir != "" || opts.shard != "" || !slices.Equal(opts.testArgs, []string{"-race", "./..."}) {
		t.Fatalf("parseCLI default = (%+v, %v)", opts, err)
	}
	opts, err = parseCLI([]string{"--dir", "tests", "--", "go", "test", "-race", "./..."})
	if err != nil || opts.dir != "tests" || opts.shard != "" || !slices.Equal(opts.testArgs, []string{"-race", "./..."}) {
		t.Fatalf("parseCLI dir = (%+v, %v)", opts, err)
	}
	opts, err = parseCLI([]string{"--shard", "adoption-0/5", "--", "go", "test", "-tags=integration"})
	if err != nil || opts.dir != "" || opts.shard != "adoption-0/5" || !slices.Equal(opts.testArgs, []string{"-tags=integration"}) {
		t.Fatalf("parseCLI shard = (%+v, %v)", opts, err)
	}
	for _, bad := range [][]string{
		nil,
		{"--dir", "", "--", "go", "test"},
		{"--dir", "tests", "--dir", "other", "--", "go", "test"},
		{"--dir", "tests", "--shard", "adoption-0/5", "--", "go", "test"},
		{"--shard", "", "--", "go", "test"},
		{"--shard", "a", "--shard", "b", "--", "go", "test"},
		{"go", "test", "./..."},
		{"--", "go", "build", "./..."},
	} {
		if _, err := parseCLI(bad); err == nil {
			t.Fatalf("parseCLI(%v) unexpectedly succeeded", bad)
		}
	}
}

func TestSplitArgsByModule(t *testing.T) {
	got := splitArgsByModule([]string{"-race", "-count=1", "./..."})
	if len(got) != 1 || got[0].dir != "" || !slices.Equal(got[0].testArgs, []string{"-race", "-count=1", "./..."}) {
		t.Fatalf("root-only split = %+v", got)
	}

	got = splitArgsByModule([]string{"-race", "-run", "^TestTypeScriptClient$", "./tests/integration/invitations/integration"})
	if len(got) != 1 || got[0].dir != "tests" || !slices.Equal(got[0].testArgs, []string{"-race", "-run", "^TestTypeScriptClient$", "./integration/invitations/integration"}) {
		t.Fatalf("tests-only split = %+v", got)
	}

	got = splitArgsByModule([]string{"--tags", "keycloak", "--run", "^TestLogin$", "./tests/authentication/keycloak"})
	if len(got) != 1 || got[0].dir != "tests" || !slices.Equal(got[0].testArgs, []string{"--tags", "keycloak", "--run", "^TestLogin$", "./authentication/keycloak"}) {
		t.Fatalf("double-dash flags split = %+v", got)
	}

	got = splitArgsByModule([]string{"-p=1", "-parallel=1", "./examples/audit/integration", "./tests/integration/booking/integration"})
	if len(got) != 2 ||
		got[0].dir != "" || !slices.Equal(got[0].testArgs, []string{"-p=1", "-parallel=1", "./examples/audit/integration"}) ||
		got[1].dir != "tests" || !slices.Equal(got[1].testArgs, []string{"-p=1", "-parallel=1", "./integration/booking/integration"}) {
		t.Fatalf("mixed split = %+v", got)
	}
}

func TestFinalizeVerification(t *testing.T) {
	const mod = "example.com/backend"

	t.Run("passesWithRequiredPackagesAndTests", func(t *testing.T) {
		stream := `{"Action":"start","Package":"example.com/backend/internal/platform/jobs/jobstest"}
{"Action":"output","Package":"example.com/backend/internal/platform/jobs/jobstest","Output":"?   \texample.com/backend/internal/platform/jobs/jobstest\t[no test files]\n"}
{"Action":"skip","Package":"example.com/backend/internal/platform/jobs/jobstest"}
{"Action":"start","Package":"example.com/backend/internal/platform/web"}
{"Action":"run","Package":"example.com/backend/internal/platform/web","Test":"TestServe"}
{"Action":"output","Package":"example.com/backend/internal/platform/web","Test":"TestServe","Output":"=== RUN   TestServe\n","OutputType":"frame"}
{"Action":"output","Package":"example.com/backend/internal/platform/web","Test":"TestServe","Output":"ok detail\n"}
{"Action":"pass","Package":"example.com/backend/internal/platform/web","Test":"TestServe"}
{"Action":"pass","Package":"example.com/backend/internal/platform/web"}
`
		var live bytes.Buffer
		v := testevents.NewEventVerifier(&live)
		v.Read(strings.NewReader(stream))
		res, err := finalizeVerification(
			v, nil, nil, mod,
			[]string{"internal/platform/web"},
			[]testevents.RequiredTest{{Package: mod + "/internal/platform/web", Test: "TestServe"}},
		)
		if err != nil {
			t.Fatalf("finalizeVerification() error = %v", err)
		}
		if len(res.Tests) != 1 || len(res.EmptyPackages) != 1 {
			t.Fatalf("got tests=%v empty=%v", res.Tests, res.EmptyPackages)
		}
		if got := live.String(); got != "ok detail\n" {
			t.Fatalf("live output = %q, want %q", got, "ok detail\n")
		}
	})

	for _, tc := range []struct {
		name     string
		stream   string
		reqPkgs  []string
		reqTests []testevents.RequiredTest
		want     string
	}{
		{
			name: "verifier_error_propagates",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestSkipped"}
{"Action":"skip","Package":"example.com/backend/dev","Test":"TestSkipped"}
{"Action":"pass","Package":"example.com/backend/dev"}
`,
			want: "skipped tests",
		},
		{
			name: "missing_required_package_fails",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev"}
`,
			reqPkgs: []string{"dev", "tests/contract"},
			want:    "missing required packages: [tests/contract]",
		},
		{
			name: "empty_required_package_fails",
			stream: `{"Action":"start","Package":"example.com/backend/dev"}
{"Action":"run","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev","Test":"TestOne"}
{"Action":"pass","Package":"example.com/backend/dev"}
{"Action":"start","Package":"example.com/backend/tests/contract"}
{"Action":"output","Package":"example.com/backend/tests/contract","Output":"?   \texample.com/backend/tests/contract\t[no test files]\n"}
{"Action":"skip","Package":"example.com/backend/tests/contract"}
`,
			reqPkgs: []string{"dev", "tests/contract"},
			want:    "missing required packages: [tests/contract]",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := testevents.NewEventVerifier(nil)
			v.Read(strings.NewReader(tc.stream))
			_, err := finalizeVerification(v, nil, nil, mod, tc.reqPkgs, tc.reqTests)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("finalizeVerification() error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestExtractTestFuncs(t *testing.T) {
	dir := t.TempDir()
	src := `package sample

import "testing"

func TestMain(m *testing.M) {}
func TestAlpha(t *testing.T) {}
func Test_Beta(*testing.T) {}
func Test(t *testing.T) {}
func Testlower(t *testing.T) {}
func TestWithReturn(t *testing.T) error { return nil }
func TestNoParams() {}
func TestGroupedParams(first, second *testing.T) {}
func TestMultipleParams(first *testing.T, other bool) {}
func TestWrongParam(t *testing.B) {}
type holder struct{}
func (holder) TestMethod(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(dir, "sample_test.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := extractTestFuncs(dir, []string{"sample_test.go"})
	if err != nil {
		t.Fatalf("extractTestFuncs() error = %v", err)
	}
	want := []string{"Test", "TestAlpha", "Test_Beta"}
	if !slices.Equal(got, want) {
		t.Fatalf("extractTestFuncs() = %v, want %v", got, want)
	}
}

func TestResolveShard(t *testing.T) {
	const mod = "example.com/backend"
	integPkgs := []string{
		"examples/audit/integration",
		"examples/invitations/integration",
		"tests/integration/booking/integration",
		"tests/authentication/confirm/integration",
		"tests/integration/inventory/integration",
		"tests/integration/invitations/integration",
		"tests/messaging/audit/consumer",
		"tests/messaging/integration",
		"tests/messaging/orders/integration/handler",
		"tests/messaging/projection/integration",
		"tests/integration/payments/integration",
		"tests/adoption",
		"tests/authentication",
		"tests/e2e",
		"tests/integration/jetstream",
	}
	adoptionTests := []string{"TestA", "TestB", "TestC", "TestD", "TestInvitationObligations"}
	var listed []string
	listTests := func(pkg string) ([]string, error) {
		listed = append(listed, pkg)
		if pkg == "tests/adoption" {
			return adoptionTests, nil
		}
		return []string{"TestA", "TestInvitationEventMailDelivery"}, nil
	}

	var covered []string
	for _, name := range []string{"adoption-0/4", "adoption-1/4", "adoption-2/4", "adoption-3/4"} {
		plan, err := resolveShard(name, mod, integPkgs, listTests)
		if err != nil {
			t.Fatalf("resolveShard(%q) error = %v", name, err)
		}
		if !slices.Equal(plan.requiredPackages, []string{"tests/adoption"}) {
			t.Fatalf("shard %q requiredPackages = %v", name, plan.requiredPackages)
		}
		if len(plan.testArgs) == 0 || plan.testArgs[0] != "-parallel=1" {
			t.Fatalf("shard %q testArgs = %v, want -parallel=1", name, plan.testArgs)
		}
		if name == "adoption-0/4" && !slices.Equal(plan.testArgs, []string{"-parallel=1", "-run", "^(TestInvitationObligations)$", "./tests/adoption"}) {
			t.Fatalf("shard %q testArgs = %v, want the heaviest test alone", name, plan.testArgs)
		}
		for _, req := range plan.requiredTests {
			covered = append(covered, req.Test)
		}
	}
	slices.Sort(covered)
	if !slices.Equal(covered, adoptionTests) {
		t.Fatalf("sharded adoption tests = %v, want %v", covered, adoptionTests)
	}

	inv0, err := resolveShard("integration-invitations-0/2", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(inv0.testArgs, []string{"-parallel=2", "-run", "^(TestInvitationEventMailDelivery)$", "./tests/integration/invitations/integration"}) {
		t.Fatalf("integration-invitations-0/2 = (%+v, %v)", inv0, err)
	}

	listed = nil
	invitations, err := resolveShard("integration-invitations", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(invitations.testArgs, []string{"-parallel=2", "./tests/integration/invitations/integration"}) {
		t.Fatalf("integration-invitations = (%+v, %v)", invitations, err)
	}

	other, err := resolveShard("integration-other", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(other.testArgs, []string{"-p=1", "-parallel=1", "./examples/audit/integration", "./examples/invitations/integration", "./tests/integration/booking/integration", "./tests/integration/inventory/integration"}) {
		t.Fatalf("integration-other = (%+v, %v)", other, err)
	}

	payments, err := resolveShard("integration-payments", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(payments.requiredPackages, []string{"tests/authentication/confirm/integration", "tests/integration/payments/integration"}) {
		t.Fatalf("integration-payments = (%+v, %v)", payments, err)
	}

	platform, err := resolveShard("tests-and-platform", mod, integPkgs, listTests)
	if err != nil || !slices.Equal(platform.requiredPackages, []string{"tests/authentication", "tests/integration/jetstream"}) {
		t.Fatalf("tests-and-platform = (%+v, %v)", platform, err)
	}
	if len(listed) != 0 {
		t.Fatalf("package shards listed individual tests in %v", listed)
	}

	for _, bad := range []string{"adoption-4/4", "adoption--1/2", "adoption-0/0", "adoption-5/6", "unknown-shard"} {
		if _, err := resolveShard(bad, mod, integPkgs, listTests); err == nil {
			t.Fatalf("resolveShard(%q) unexpectedly succeeded", bad)
		}
	}
	if _, err := resolveShard("integration-payments", mod, nil, listTests); err == nil {
		t.Fatal("empty package shard unexpectedly succeeded")
	}
}

func TestRequiredPackagesForArgs(t *testing.T) {
	const mod = "example.com/backend"
	base := map[string]listedPkg{
		mod + "/internal/platform/web":               {ImportPath: mod + "/internal/platform/web", TestGoFiles: []string{"web_test.go"}},
		mod + "/internal/platform/rpc/peer/peertest": {ImportPath: mod + "/internal/platform/rpc/peer/peertest"},
		mod + "/internal/platform/jobs/jobstest":     {ImportPath: mod + "/internal/platform/jobs/jobstest", XTestGoFiles: []string{"jobstest_test.go"}},
		mod + "/dev/checkboundaries":                 {ImportPath: mod + "/dev/checkboundaries", TestGoFiles: []string{"main_test.go"}},
		mod + "/dev/checknoskip":                     {ImportPath: mod + "/dev/checknoskip", TestGoFiles: []string{"main_test.go"}},
	}
	singleNilshift := repoLayout{hasExamples: true, hasTests: true}
	splitNilshift := repoLayout{hasExamples: true, hasTests: true, testsSplit: true}

	unitSingle := requiredPackagesForArgs([]string{"-race", "-count=1", "./..."}, "", mod, base, singleNilshift)
	wantUnitSingle := []string{
		"dev/checkboundaries",
		"dev/checknoskip",
		"examples/http/cmd/api",
		"examples/rpc",
		"examples/worker",
		"internal/platform/jobs/jobstest",
		"internal/platform/web",
		"tests/contract",
		"tests/integration/invitations/internal/svc",
	}
	if !slices.Equal(unitSingle, wantUnitSingle) {
		t.Fatalf("unit single-module required = %v, want %v", unitSingle, wantUnitSingle)
	}

	unitSplitRoot := requiredPackagesForArgs([]string{"-race", "-count=1", "./..."}, "", mod, base, splitNilshift)
	wantUnitSplitRoot := []string{
		"dev/checkboundaries",
		"dev/checknoskip",
		"examples/http/cmd/api",
		"examples/rpc",
		"examples/worker",
		"internal/platform/jobs/jobstest",
		"internal/platform/web",
	}
	if !slices.Equal(unitSplitRoot, wantUnitSplitRoot) {
		t.Fatalf("unit split root required = %v, want %v", unitSplitRoot, wantUnitSplitRoot)
	}

	unitSplitTests := requiredPackagesForArgs([]string{"-race", "-count=1", "./..."}, "tests", mod+"/tests", nil, repoLayout{hasTests: true})
	wantUnitSplitTests := []string{
		"contract",
		"integration/invitations/internal/svc",
	}
	if !slices.Equal(unitSplitTests, wantUnitSplitTests) {
		t.Fatalf("unit split tests required = %v, want %v", unitSplitTests, wantUnitSplitTests)
	}

	integTests := requiredPackagesForArgs([]string{"-tags=integration", "./..."}, "tests", mod+"/tests", nil, repoLayout{hasTests: true})
	for _, extra := range []string{"adoption", "authentication", "e2e", "integration/jetstream"} {
		if !slices.Contains(integTests, extra) {
			t.Fatalf("integration tests required %v missing %q", integTests, extra)
		}
	}

	productSplitTests := requiredPackagesForArgs([]string{"-race", "-count=1", "./..."}, "tests", "example.org/acme/tests", map[string]listedPkg{
		"example.org/acme/tests/smoke": {ImportPath: "example.org/acme/tests/smoke", TestGoFiles: []string{"smoke_test.go"}},
	}, repoLayout{})
	if !slices.Equal(productSplitTests, []string{"smoke"}) {
		t.Fatalf("product split tests required = %v, want [smoke]", productSplitTests)
	}

	integRoot := requiredPackagesForArgs([]string{"-tags=integration", "./..."}, "", mod, base, splitNilshift)
	for _, extra := range []string{"examples/invitations/integration", "examples/audit/integration", "examples/worker/integration"} {
		if !slices.Contains(integRoot, extra) {
			t.Fatalf("integration split root required %v missing %q", integRoot, extra)
		}
	}
	if slices.Contains(integRoot, "tests/adoption") {
		t.Fatalf("integration split root unexpectedly required tests/adoption: %v", integRoot)
	}

	integSingle := requiredPackagesForArgs([]string{"-tags=integration", "./..."}, "", mod, base, singleNilshift)
	for _, extra := range []string{
		"examples/invitations/integration",
		"examples/audit/integration",
		"examples/worker/integration",
		"tests/adoption",
		"tests/authentication",
		"tests/e2e",
		"tests/integration/jetstream",
	} {
		if !slices.Contains(integSingle, extra) {
			t.Fatalf("integration single root required %v missing %q", integSingle, extra)
		}
	}

	kc := requiredPackagesForArgs([]string{"-tags", "keycloak", "./tests/authentication/keycloak"}, "", mod, base, splitNilshift)
	if !slices.Equal(kc, []string{"tests/authentication/keycloak"}) {
		t.Fatalf("keycloak root required = %v", kc)
	}
	kcTests := requiredPackagesForArgs([]string{"-tags", "keycloak", "./authentication/keycloak"}, "tests", mod+"/tests", nil, repoLayout{hasTests: true})
	if !slices.Equal(kcTests, []string{"authentication/keycloak"}) {
		t.Fatalf("keycloak tests required = %v", kcTests)
	}

	productBase := map[string]listedPkg{
		"example.org/acme/internal/platform/web":               {ImportPath: "example.org/acme/internal/platform/web", TestGoFiles: []string{"web_test.go"}},
		"example.org/acme/internal/platform/rpc/peer/peertest": {ImportPath: "example.org/acme/internal/platform/rpc/peer/peertest"},
		"example.org/acme/dev/checknoskip":                     {ImportPath: "example.org/acme/dev/checknoskip", TestGoFiles: []string{"main_test.go"}},
		"example.org/acme/services/approvals":                  {ImportPath: "example.org/acme/services/approvals", TestGoFiles: []string{"approvals_test.go"}},
		"example.org/acme/services/approvals/cmd/approvals":    {ImportPath: "example.org/acme/services/approvals/cmd/approvals"},
	}
	wantProduct := []string{
		"dev/checknoskip",
		"internal/platform/web",
		"services/approvals",
	}
	productUnit := requiredPackagesForArgs([]string{"-race", "-count=1", "./..."}, "", "example.org/acme", productBase, repoLayout{})
	if !slices.Equal(productUnit, wantProduct) {
		t.Fatalf("product unit required = %v, want %v", productUnit, wantProduct)
	}
	productInteg := requiredPackagesForArgs([]string{"-tags=integration", "./..."}, "", "example.org/acme", productBase, repoLayout{})
	if !slices.Equal(productInteg, wantProduct) {
		t.Fatalf("product integration required = %v, want %v", productInteg, wantProduct)
	}
	productKeycloak := requiredPackagesForArgs([]string{"-tags=keycloak", "./services/approvals"}, "", "example.org/acme", productBase, repoLayout{})
	if len(productKeycloak) != 0 {
		t.Fatalf("product keycloak required = %v, want empty", productKeycloak)
	}
}

func TestBalanceTestShards(t *testing.T) {
	tests := []string{"TestHeavyA", "TestHeavyB", "TestLight1", "TestLight2", "TestLight3"}
	weights := map[string]int{"TestHeavyA": 4, "TestHeavyB": 4}
	buckets := balanceTestShards(tests, weights, 2)
	if !slices.Equal(buckets[0], []string{"TestHeavyA", "TestLight1", "TestLight3"}) ||
		!slices.Equal(buckets[1], []string{"TestHeavyB", "TestLight2"}) {
		t.Fatalf("unexpected balanced buckets: %v", buckets)
	}
}

func TestRunProductCheckoutWithoutExamplesOrTests(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("GOWORK", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")

	write := func(rel, content string) {
		t.Helper()
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write("go.mod", "module example.org/acme\n\ngo 1.27.5\n")
	write("internal/platform/svc/svc.go", "package svc\n")
	write("internal/platform/svc/svc_test.go", "package svc\n\nimport \"testing\"\n\nfunc TestSvc(t *testing.T) {}\n")
	write("approvals/approvals.go", "package approvals\n")
	write("approvals/approvals_test.go", "package approvals\n\nimport \"testing\"\n\nfunc TestApprove(t *testing.T) {}\n")
	write("approvals/cmd/approvals/main.go", "package main\n\nfunc main() {}\n")

	var stdout, stderr bytes.Buffer
	if err := run(t.Context(), []string{"--", "go", "test", "-count=1", "./..."}, &stdout, &stderr); err != nil {
		t.Fatalf("product checkout without examples or tests failed: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "2 tests and subtests passed, 0 skipped, 1 packages without test files") {
		t.Fatalf("unexpected summary: %q", stdout.String())
	}

	write("tests/smoke_test.go", "package smoke_test\n\nimport \"testing\"\n\nfunc TestSmoke(t *testing.T) {}\n")
	write("examples/demo/demo_test.go", "package demo_test\n\nimport \"testing\"\n\nfunc TestDemo(t *testing.T) {}\n")
	stdout.Reset()
	stderr.Reset()
	if err := run(t.Context(), []string{"--", "go", "test", "-count=1", "./..."}, &stdout, &stderr); err != nil {
		t.Fatalf("product checkout with product tests/ and examples/ failed: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "4 tests and subtests passed, 0 skipped, 1 packages without test files") {
		t.Fatalf("unexpected summary with product tests/examples: %q", stdout.String())
	}
	write("tests/smoke_test.go", "package smoke_test\n\nimport \"testing\"\n\nfunc TestSmoke(t *testing.T) { t.Skip(\"disabled\") }\n")
	stdout.Reset()
	stderr.Reset()
	if err := run(t.Context(), []string{"--", "go", "test", "-count=1", "./..."}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "skipped tests") {
		t.Fatalf("skipped product tests/ error = %v, want skipped tests", err)
	}
	write("tests/smoke_test.go", "package smoke_test\n\nimport \"testing\"\n\nfunc TestSmoke(t *testing.T) {}\n")

	write("approvals/approvals_test.go", "package approvals\n\nimport \"testing\"\n\nfunc TestApprove(t *testing.T) { t.Skip(\"disabled\") }\n")
	stdout.Reset()
	stderr.Reset()
	if err := run(t.Context(), []string{"--", "go", "test", "-count=1", "./..."}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "skipped tests") {
		t.Fatalf("skipped product test error = %v, want skipped tests", err)
	}

	write("approvals/approvals_test.go", "package approvals\n")
	stdout.Reset()
	stderr.Reset()
	if err := run(t.Context(), []string{"--", "go", "test", "-count=1", "./..."}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "missing required packages: [approvals]") {
		t.Fatalf("empty product test file error = %v, want missing required packages: [approvals]", err)
	}

	write("approvals/approvals_test.go", "package approvals\n\nimport \"testing\"\n\nfunc TestApprove(t *testing.T) {}\n")
	if err := os.Remove(filepath.Join(root, "internal", "platform", "svc", "svc_test.go")); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if err := run(t.Context(), []string{"--", "go", "test", "-count=1", "./..."}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "missing required packages: [internal/platform/svc]") {
		t.Fatalf("untested platform package error = %v, want missing required packages: [internal/platform/svc]", err)
	}
}

func TestDetectRepoLayout(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)

	if got := detectRepoLayout(""); got != (repoLayout{}) {
		t.Fatalf("empty layout = %+v, want zero", got)
	}
	if err := os.WriteFile(filepath.Join(root, "examples"), []byte("not a dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := detectRepoLayout(""); got != (repoLayout{}) {
		t.Fatalf("file named examples layout = %+v, want zero", got)
	}
	if err := os.Remove(filepath.Join(root, "examples")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "examples", "demo"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "tests", "smoke"), 0o750); err != nil {
		t.Fatal(err)
	}
	if got := detectRepoLayout(""); got != (repoLayout{}) {
		t.Fatalf("product examples/tests layout = %+v, want zero", got)
	}
	for _, rel := range []string{
		"examples/http",
		"examples/invitations",
		"tests/contract",
		"tests/integration/invitations",
	} {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(rel)), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	if got := detectRepoLayout(""); got != (repoLayout{hasExamples: true, hasTests: true}) {
		t.Fatalf("single-module layout = %+v", got)
	}
	if err := os.WriteFile(filepath.Join(root, "tests", "go.mod"), []byte("module example.com/backend/tests\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := detectRepoLayout(""); got != (repoLayout{hasExamples: true, hasTests: true, testsSplit: true}) {
		t.Fatalf("split-module layout = %+v", got)
	}
	if got := detectRepoLayout("tests"); got != (repoLayout{hasTests: true}) {
		t.Fatalf("tests subdir layout = %+v", got)
	}
}
