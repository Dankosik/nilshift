package secretfile_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/service/secretfile"
)

func writeSecret(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReadAcceptsSingleLineSecretsAndPreservesSpaces(t *testing.T) {
	const spaced = " \tliteral+%?&secret=value\t "
	long := strings.Repeat("a", 64<<10) + "z"
	for _, tc := range []struct {
		name, content, want string
	}{
		{"no_newline", spaced, spaced},
		{"single_lf", spaced + "\n", spaced},
		{"single_crlf", spaced + "\r\n", spaced},
		{"long_line", long + "\r\n", long},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "secret")
			writeSecret(t, path, tc.content)
			got, err := secretfile.Read(path)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("Read() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestReadAcceptsGroupAndWorldReadableFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "readable")
	writeSecret(t, path, "api-key-value\n")
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0o044 != 0o044 {
		t.Fatalf("chmod 0644 did not persist: info=%v err=%v", info, err)
	}
	if got, err := secretfile.Read(path); got != "api-key-value" || err != nil {
		t.Fatalf("Read() = %q, %v", got, err)
	}
}

func TestReadReportsSecretSizeLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	secret := strings.Repeat("x", 1<<20)
	writeSecret(t, path, secret)
	if got, err := secretfile.Read(path); got != secret || err != nil {
		t.Fatalf("secret at size limit: got %d bytes and %v", len(got), err)
	}
	writeSecret(t, path, secret+"\n")
	got, err := secretfile.Read(path)
	if got != "" || !errors.Is(err, regfile.ErrTooLarge) || strings.Contains(err.Error(), path) {
		t.Fatalf("expected a redacted size limit and no secret, got %d bytes and %v", len(got), err)
	}
}

func TestReadRejectsInvalidFilesAndContentsWithoutDisclosure(t *testing.T) {
	const canary = "SecretCanaryValue441"
	checkFailure := func(t *testing.T, path string, want error) {
		t.Helper()
		got, err := secretfile.Read(path)
		if got != "" || !errors.Is(err, want) {
			t.Fatalf("Read() returned %d bytes and %v, want no secret and %v", len(got), err, want)
		}
		if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), filepath.Dir(path)) {
			t.Fatalf("Read() disclosed secret or path: %q", err)
		}
	}

	t.Run("missing", func(t *testing.T) {
		checkFailure(t, filepath.Join(t.TempDir(), canary), regfile.ErrRead)
	})

	for name, content := range map[string]string{
		"empty_file":       "",
		"only_lf":          "\n",
		"only_crlf":        "\r\n",
		"spaces_only":      " \t\r\n",
		"double_lf":        canary + "\n\n",
		"double_crlf":      canary + "\r\n\r\n",
		"bare_trailing_cr": canary + "\r",
		"double_cr_lf":     canary + "\r\r\n",
		"internal_lf":      canary + "\nsecond",
		"internal_cr":      canary + "\rsecond",
		"nul_byte":         canary + "\x00tail",
		"late_nul":         strings.Repeat("x", 64<<10) + "\x00" + canary,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), canary)
			writeSecret(t, path, content)
			checkFailure(t, path, secretfile.ErrInvalid)
		})
	}
}
