package adoptiontest_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func writeModuleFile(t *testing.T, dir, rel, content string) {
	t.Helper()
	path := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyGoTestRealRuns(t *testing.T) {
	t.Setenv("GOFLAGS", "-invalid-ambient-flag")
	t.Setenv("GOWORK", filepath.Join(t.TempDir(), "missing.work"))
	dir := t.TempDir()
	writeModuleFile(t, dir, "go.mod", "module example.org/check\n\ngo 1.27.5\n")
	writeModuleFile(t, dir, "notests/a.go", "package notests\nfunc Value() int { return 1 }\n")
	writeModuleFile(t, dir, "beta/b_test.go", "package beta\nimport \"testing\"\nfunc TestBeta(t *testing.T) {}\n")
	writeModuleFile(t, dir, "alpha/a_test.go", `package alpha
import (
	"fmt"
	"os"
	"testing"
)
func TestAlpha(t *testing.T) {
	fmt.Fprintln(os.Stderr, "stderr-diagnostic-not-json")
	t.Run("second", func(t *testing.T) {})
	t.Run("first", func(t *testing.T) {})
}
`)
	got := adoptiontest.RunGoTestResult(t, dir, []string{"-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/check/alpha", Test: "TestAlpha/first"},
		adoptiontest.RequiredTest{Package: "example.org/check/beta", Test: "TestBeta"},
	)
	wantPkgs := []string{"example.org/check/alpha", "example.org/check/beta"}
	wantTests := []adoptiontest.RequiredTest{
		{Package: "example.org/check/alpha", Test: "TestAlpha"},
		{Package: "example.org/check/alpha", Test: "TestAlpha/first"},
		{Package: "example.org/check/alpha", Test: "TestAlpha/second"},
		{Package: "example.org/check/beta", Test: "TestBeta"},
	}
	if !slices.Equal(got.Packages, wantPkgs) || !slices.Equal(got.Tests, wantTests) {
		t.Fatalf("got (%v, %v), want (%v, %v)", got.Packages, got.Tests, wantPkgs, wantTests)
	}
}
