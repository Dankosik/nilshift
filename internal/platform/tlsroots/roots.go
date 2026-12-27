package tlsroots

import (
	"crypto/x509"
	"errors"

	"example.com/backend/internal/platform/regfile"
)

const (
	System               = "system"
	maxBundleBytes int64 = 4 << 20
)

var ErrInvalid = errors.New("CA file must contain valid PEM certificates")

func Load(source string) (*x509.CertPool, error) {
	if source == System {
		roots, err := x509.SystemCertPool()
		if err != nil || roots == nil {
			return nil, errors.New("system CA certificates cannot be read")
		}
		return roots, nil
	}
	return LoadFile(source)
}

func LoadFile(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, ErrInvalid
	}
	pemBytes, err := regfile.Read(path, maxBundleBytes)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemBytes) {
		return nil, ErrInvalid
	}
	return roots, nil
}
