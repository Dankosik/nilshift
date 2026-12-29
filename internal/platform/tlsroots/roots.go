package tlsroots

import (
	"crypto/x509"
	"encoding/pem"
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
	certs, err := ReadCertificates(path)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	for _, cert := range certs {
		roots.AddCert(cert)
	}
	return roots, nil
}

func ReadCertificates(path string) ([]*x509.Certificate, error) {
	if path == "" {
		return nil, ErrInvalid
	}
	pemBytes, err := regfile.Read(path, maxBundleBytes)
	if err != nil {
		return nil, err
	}
	var certs []*x509.Certificate
	for block, rest := pem.Decode(pemBytes); block != nil; block, rest = pem.Decode(rest) {
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, ErrInvalid
		}
		if len(block.Headers) == 0 {
			certs = append(certs, cert)
		}
	}
	if len(certs) == 0 {
		return nil, ErrInvalid
	}
	return certs, nil
}
