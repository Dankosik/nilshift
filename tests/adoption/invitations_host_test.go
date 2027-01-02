//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestInvitationHostAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	copyInvitationProfile(t, root, dir, "jobs")
	const compact = productService + "/compact"
	const host = compact + "/host"
	const pkg = "example.org/acme/" + host
	adoptiontest.CopyTreeSkipTests(t, root+"/examples/invitations", dir+"/"+compact, map[string]bool{"integration": true})
	check(t, os.CopyFS(dir+"/"+host, os.DirFS("testdata/invitationshost")))
	rewriteProduct(t, dir,
		pathRewrite{old: "examples/invitations", new: compact},
		pathRewrite{old: "tests/integration/invitations", new: productService})
	run(t, dir, "go", "mod", "edit", "-require=github.com/go-kratos/kratos/v3@v3.0.0", "-require=github.com/kr/text@v0.2.0")
	write(t, dir+"/go.sum", append(read(t, dir+"/go.sum"), read(t, dir+"/"+host+"/kratos.sum")...))
	runEnv(t, dir, []string{"GOPROXY=" + os.Getenv("GOPROXY")}, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "tidy", "-diff")
	run(t, dir, "go", "mod", "verify")
	adoptiontest.Product(t, dir)
	assertNoTemplateReferences(t, dir)
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./" + host},
		adoptiontest.RequiredTest{Package: pkg, Test: "TestHostChange/compact"},
		adoptiontest.RequiredTest{Package: pkg, Test: "TestHostChange/full"})
}
