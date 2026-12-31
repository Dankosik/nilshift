//go:build integration

package adoption_test

import (
	"bytes"
	"path/filepath"
	"testing"
)

func previousProductRoot(t *testing.T, product string) string {
	t.Helper()
	const revision = "ac6ca9b9f54b1eb15a7c92494f0a6d1e9986c4e0"
	dir := t.TempDir()
	archive := filepath.Join(dir, "source.tar")
	run(t, "../..", "git", "archive", "--output="+archive, revision)
	run(t, dir, "tar", "-xf", archive)
	t.Logf("%s predecessor source %s", product, revision)
	return dir
}

func copyOperation(t *testing.T, dir, src, dst string, files ...string) {
	t.Helper()
	from := []byte("package " + filepath.Base(src) + "_test\n")
	to := "package " + filepath.Base(dst) + "\n"
	for _, file := range files {
		path := filepath.Join(src, file+"_test.go")
		body, ok := bytes.CutPrefix(read(t, path), from)
		if !ok {
			t.Fatalf("unexpected package declaration in %s", path)
		}
		write(t, filepath.Join(dir, dst, file+".go"), append([]byte(to), body...))
	}
}
