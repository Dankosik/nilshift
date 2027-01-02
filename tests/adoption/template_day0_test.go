//go:build integration

package adoption_test

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestTemplateDay0(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)

	dir := t.TempDir()
	copyTemplateDay0(t, root, dir)

	for _, absent := range []string{"tests", "examples", ".github"} {
		if _, statErr := os.Stat(filepath.Join(dir, absent)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("expected %s to be absent in Day-0 checkout, stat err = %v", absent, statErr)
		}
	}

	const productModule = "example.org/acme"
	rewriteProductModule(t, dir, productModule)

	lintCfg := string(read(t, filepath.Join(dir, ".golangci.yml")))
	if !strings.Contains(lintCfg, "prefix("+productModule+")") || strings.Contains(lintCfg, "example.com/backend") {
		t.Fatalf(".golangci.yml was not rewritten to %s", productModule)
	}

	write(t, filepath.Join(dir, "buf.yaml"), []byte(day0BufYAML))
	stageDay0ApprovalsService(t, dir, productModule)
	run(t, dir, "git", "init", "-q", "-b", "main")

	toolsBin := filepath.Join(root, ".tools", "bin")
	toolsEnv := []string{
		"TOOLS_BIN=" + toolsBin,
		"PATH=" + toolsBin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}

	runEnv(t, dir, toolsEnv, "go", "run", "./dev/generate", "generate", "http", "services/approvals/api")
	genSrc := string(read(t, filepath.Join(dir, "services", "approvals", "internal", "api", "api.gen.go")))
	if !strings.Contains(genSrc, "ApproverEmail string") || strings.Contains(genSrc, "openapi_types") {
		t.Fatalf("bearer.yaml did not map format: email to string:\n%s", genSrc)
	}
	runEnv(t, dir, toolsEnv, "go", "run", "./dev/generate", "check")

	runEnv(t, dir, toolsEnv, "go", "mod", "tidy")
	runEnv(t, dir, toolsEnv, "go", "mod", "verify")
	adoptiontest.Product(t, dir)

	runEnv(t, dir, toolsEnv, "buf", "lint")
	runEnv(t, dir, toolsEnv, "buf", "format", "-d", "--exit-code")
	runEnv(t, dir, toolsEnv, "go", "run", "./dev/checkconfigs")

	runEnv(t, dir, toolsEnv, "go", "run", "./dev/checkboundaries")
	runEnv(t, dir, toolsEnv, "just", "boundaries")

	runEnv(t, dir, toolsEnv, "bash", "dev/migrations.sh", "add", "services/approvals/schema/migrations", "receipts")
	runEnv(t, dir, toolsEnv, "bash", "dev/migrations.sh", "check", "services/approvals/schema/migrations")
	runEnv(t, dir, toolsEnv, "just", "check-migrations")

	out := runEnv(t, dir, toolsEnv, "go", "run", "./dev/checknoskip", "--", "go", "test", "-count=1",
		"./services/approvals/...", "./internal/platform/service/...",
		"./dev/checkboundaries", "./dev/checkconfigs", "./dev/checknoskip/...")
	if !strings.Contains(out, "0 skipped") {
		t.Fatalf("targeted checknoskip summary = %q", out)
	}

	runEnv(t, dir, toolsEnv, "just", "build-linux")
	runEnv(t, dir, toolsEnv, "just", "check-typescript")

	assertDay0Refusals(t, dir, toolsEnv, productModule)
}

func copyTemplateDay0(t *testing.T, root, dst string) {
	t.Helper()
	skip := map[string]bool{
		".codegraph": true,
		".git":       true,
		".github":    true,
		".tools":     true,
		"examples":   true,
		"tests":      true,
	}
	entries, err := os.ReadDir(root)
	check(t, err)
	for _, entry := range entries {
		name := entry.Name()
		if skip[name] {
			continue
		}
		srcPath := filepath.Join(root, name)
		dstPath := filepath.Join(dst, name)
		if entry.IsDir() {
			check(t, os.CopyFS(dstPath, os.DirFS(srcPath)))
			continue
		}
		write(t, dstPath, read(t, srcPath))
	}
}

func stageDay0ApprovalsService(t *testing.T, dir, module string) {
	t.Helper()
	write(t, filepath.Join(dir, "services", "approvals", "approvals.go"), []byte(day0ApprovalsGo))
	write(t, filepath.Join(dir, "services", "approvals", "approvals_test.go"), []byte(day0ApprovalsTestGo))
	write(t, filepath.Join(dir, "services", "approvals", "cmd", "approvals", "main.go"), []byte(strings.ReplaceAll(day0ApprovalsMainGo, "__MODULE__", module)))
	write(t, filepath.Join(dir, "services", "approvals", "api", "openapi.yaml"), []byte(day0ApprovalsOpenAPI))
	bearer := string(read(t, filepath.Join(dir, "dev", "generate", "bearer.yaml")))
	bearer = strings.Replace(bearer, "../../dev/generate/bearer.tmpl", "../../../dev/generate/bearer.tmpl", 1)
	write(t, filepath.Join(dir, "services", "approvals", "api", "oapi-codegen.yaml"), []byte(bearer))
}

func assertDay0Refusals(t *testing.T, dir string, toolsEnv []string, module string) {
	t.Helper()
	testPath := filepath.Join(dir, "services", "approvals", "approvals_test.go")
	write(t, testPath, []byte("package approvals_test\n\nimport \"testing\"\n\nfunc TestDecide(t *testing.T) { t.Skip(\"disabled\") }\n"))
	expectCommandFailure(t, dir, toolsEnv, "skipped tests", "go", "run", "./dev/checknoskip", "--", "go", "test", "-count=1", "./services/approvals/...")
	write(t, testPath, []byte(day0ApprovalsTestGo))

	mainPath := filepath.Join(dir, "services", "approvals", "cmd", "approvals", "main.go")
	badMain := "package main\n\nimport _ \"" + module + "/internal/platform/mail/smtpworker\"\n\nfunc main() {}\n"
	write(t, mainPath, []byte(badMain))
	expectCommandFailure(t, dir, toolsEnv, "serving commands cannot link background dependencies", "go", "run", "./dev/checkboundaries")
	write(t, mainPath, []byte(strings.ReplaceAll(day0ApprovalsMainGo, "__MODULE__", module)))
}

func expectCommandFailure(t *testing.T, dir string, extraEnv []string, wantSubstr, name string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), name, args...)
	cmd.Dir = dir
	cmd.Env = isolatedEnv(extraEnv...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	if err == nil {
		t.Fatalf("%s %v unexpectedly succeeded:\n%s", name, args, out.String())
	}
	if !strings.Contains(out.String(), wantSubstr) {
		t.Fatalf("%s %v output = %q, want substring %q", name, args, out.String(), wantSubstr)
	}
}

const day0BufYAML = `version: v2
modules:
  - path: internal/platform/messaging/event/api
lint:
  use:
    - STANDARD
    - UNARY_RPC
    - STABLE_PACKAGE_NO_IMPORT_UNSTABLE
  disallow_comment_ignores: true
breaking:
  use:
    - FILE
`

const day0ApprovalsGo = `// Package approvals implements a sample Day-0 product capability.
package approvals

// Decide approves positive amounts.
func Decide(amountCents int64) bool {
	return amountCents > 0
}
`

const day0ApprovalsTestGo = `package approvals_test

import (
	"testing"

	"example.org/acme/services/approvals"
)

func TestDecide(t *testing.T) {
	if !approvals.Decide(100) || approvals.Decide(0) {
		t.Fatal("unexpected decision")
	}
}
`

const day0ApprovalsMainGo = `package main

import (
	"__MODULE__/internal/platform/service"
	"__MODULE__/services/approvals"
	"__MODULE__/services/approvals/internal/api"
)

func main() {
	var cfg service.LocalConfig
	var req api.CreateApprovalRequest
	_ = cfg
	_ = req.ApproverEmail
	_ = approvals.Decide(1)
}
`

const day0ApprovalsOpenAPI = `openapi: 3.0.3
info:
  title: Approvals API
  version: 1.0.0
components:
  securitySchemes:
    bearerAuth:
      type: http
      scheme: bearer
  schemas:
    CreateApprovalRequest:
      type: object
      required:
        - approver_email
      properties:
        approver_email:
          type: string
          format: email
paths:
  /v1/approvals:
    post:
      operationId: createApproval
      security:
        - bearerAuth:
            - approvals:write
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/CreateApprovalRequest'
      responses:
        '201':
          description: Created
`
