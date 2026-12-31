//go:build integration

package adoption_test

import (
	"bytes"
	"path/filepath"
	"testing"
)

func copyOperation(t *testing.T, dir, src, dst string, files ...string) {
	t.Helper()
	from := []byte("package " + filepath.Base(src) + "_test\n")
	to := "package " + filepath.Base(dst) + "\n"
	for _, file := range files {
		path := filepath.Join("../../internal/platform", src, file+"_test.go")
		body, ok := bytes.CutPrefix(read(t, path), from)
		if !ok {
			t.Fatalf("unexpected package declaration in %s", path)
		}
		write(t, filepath.Join(dir, dst, file+".go"), append([]byte(to), body...))
	}
}
