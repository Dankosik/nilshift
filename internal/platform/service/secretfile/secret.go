// Package secretfile provides a Layer 1 loader for single-line secret files.
//
// Files are read through regfile with a 1 MiB ceiling so non-regular files and
// oversized inputs fail closed without exposing file contents in errors.
package secretfile

import (
	"errors"
	"strings"

	"example.com/backend/internal/platform/service/regfile"
)

const maxSecretBytes int64 = 1 << 20

// ErrInvalid reports that a secret file was blank or contained embedded NUL,
// CR, or LF characters after stripping a single optional trailing newline.
var ErrInvalid = errors.New("secret must be one non-blank line without NUL or line breaks")

// Read reads a regular secret file up to 1 MiB, strips a single optional
// trailing LF or CRLF, and returns the secret value. Returns ErrInvalid if the
// remaining value is blank or contains NUL, CR, or LF, or returns regfile
// sentinel errors on file read failures.
func Read(path string) (string, error) {
	data, err := regfile.Read(path, maxSecretBytes)
	if err != nil {
		return "", err
	}
	secret, hasLF := strings.CutSuffix(string(data), "\n")
	if hasLF {
		secret = strings.TrimSuffix(secret, "\r")
	}
	if strings.TrimSpace(secret) == "" || strings.ContainsAny(secret, "\x00\r\n") {
		return "", ErrInvalid
	}
	return secret, nil
}
