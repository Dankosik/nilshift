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
	secret := string(data)
	if line, ok := strings.CutSuffix(secret, "\n"); ok {
		secret = strings.TrimSuffix(line, "\r")
	}
	if strings.TrimSpace(secret) == "" || strings.ContainsAny(secret, "\x00\r\n") {
		return "", ErrInvalid
	}
	return secret, nil
}
