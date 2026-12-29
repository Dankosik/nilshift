package secretfile

import (
	"errors"
	"strings"

	"example.com/backend/internal/platform/regfile"
)

const maxSecretBytes int64 = 1 << 20

var ErrInvalid = errors.New("secret must be one non-blank line without NUL or line breaks")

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
