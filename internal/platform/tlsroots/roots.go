package tlsroots

import (
	"bytes"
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
		if roots.Equal(x509.NewCertPool()) {
			return nil, ErrInvalid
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
	return ParseCertificates(pemBytes)
}

func pemBoundaryCount(data []byte) int {
	boundaries := 0
	for line := range bytes.Lines(data) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] != '-' {
			continue
		}
		fields := bytes.Fields(bytes.TrimLeft(line, "-"))
		if len(fields) > 0 && (string(fields[0]) == "BEGIN" || string(fields[0]) == "END") {
			boundaries++
		}
	}
	return boundaries
}

func ParseCertificates(data []byte) ([]*x509.Certificate, error) {
	boundaries := pemBoundaryCount(data)
	var certs []*x509.Certificate
	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		boundaries -= 2
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil || len(block.Headers) != 0 {
			return nil, ErrInvalid
		}
		certs = append(certs, cert)
	}
	if len(certs) == 0 || boundaries != 0 {
		return nil, ErrInvalid
	}
	return certs, nil
}
