//go:build integration

package adoption_test

import (
	"bytes"
	"encoding/json/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInvitationCreateReplayAdoption(t *testing.T) {
	l := newLab(t)
	const pkg = productService + "/integration"
	check(t, os.CopyFS(filepath.Join(l.checkout, pkg), os.DirFS(l.root+"/tests/integration/invitations/testdata/integration")))
	l.copyInvitations(t, "jobs")
	invitationBindings(t, l.root, l.checkout, productService)
	regenerateOpenAPI(t, l.root, filepath.Join(l.checkout, productService, "jobs"))
	run(t, l.checkout, "go", "mod", "tidy")
	assertNoTemplateReferences(t, l.checkout)
	mod := adoptiontest.Product(t, l.checkout)
	deps := run(t, l.checkout, "go", "list", "-mod=readonly", "-tags=integration", "-deps", "-test", "./"+pkg)
	adoptiontest.Paths(strings.Fields(deps)).Reject(t, "example.com/backend", "example.com/backend/", mod.Module.Mod.Path+"/tests/")

	for _, name := range []string{
		"TestCreateReplay", "TestCreateConcurrent", "TestCreateEnqueueRollback",
		"TestCreateLostHTTPReply", "TestCreateLostCommitReply", "TestCreateReplayAccess",
	} {
		t.Run(name, func(t *testing.T) {
			cluster := pgtest.StartFrom(t, l.checkout)
			cluster.Provision(t, filepath.Join(l.checkout, productService, "jobs"), "invitations", "app,worker")
			cfg := cluster.Config("invitations_app")
			cfg.MaxConns = 1
			data, err := json.Marshal(map[string]any{
				"App": cfg, "Observer": cluster.DSN("invitations_migrator"), "Control": cluster.AdminDSN("invitations"),
			})
			check(t, err)
			path := filepath.Join(t.TempDir(), "postgres.json")
			check(t, os.WriteFile(path, data, 0o600))

			cmd := exec.CommandContext(t.Context(), "go", "test", "-json", "-mod=readonly", "-count=1", "-race",
				"-tags=integration", "-timeout=1m", "-run", "^"+regexp.QuoteMeta(name)+"$", "./"+pkg)
			cmd.Dir = l.checkout
			cmd.Env = slices.DeleteFunc(isolatedEnv("INVITATIONS_TEST_CONFIG="+path), func(s string) bool { return strings.HasPrefix(s, "PG") })
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err = cmd.Run()
			required := adoptiontest.RequiredTest{Package: mod.Module.Mod.Path + "/" + pkg, Test: name}
			_, verifyErr := adoptiontest.VerifyGoTestResult(stdout.Bytes(), stderr.Bytes(), err, required)
			check(t, verifyErr)
		})
	}
}
