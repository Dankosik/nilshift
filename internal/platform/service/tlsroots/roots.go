// Package tlsroots provides a Layer 1 X.509 CA trust-pool loader and strict
// PEM certificate bundle parser.
//
// File reads enforce regular files up to 4 MiB via regfile, and PEM parsing
// fails closed on empty bundles, headered blocks, untrimmed block labels, or
// unmatched BEGIN/END boundary lines.
package tlsroots

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"strings"

	"example.com/backend/internal/platform/service/regfile"
)

const (
	// System is the source token instructing Load to read the host OS trust store.
	System               = "system"
	maxBundleBytes int64 = 4 << 20
)

var (
	// ErrInvalid reports malformed, headered, or empty PEM certificate material,
	// or an empty system certificate pool.
	ErrInvalid    = errors.New("CA file must contain valid PEM certificates")
	errSystemRead = errors.New("system CA certificates cannot be read")
)

// Load returns a certificate pool from the host system trust store when source
// equals System (failing with ErrInvalid if the pool is empty), or from the
// regular PEM file at source via LoadFile otherwise.
func Load(source string) (*x509.CertPool, error) {
	if source != System {
		return LoadFile(source)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, errSystemRead
	}
	if roots.Equal(x509.NewCertPool()) {
		return nil, ErrInvalid
	}
	return roots, nil
}

// LoadFile reads a regular PEM bundle up to 4 MiB via ReadCertificates and
// returns a fresh CertPool containing all parsed certificates.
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

// ReadCertificates reads a regular file up to 4 MiB at path and parses its PEM
// certificates with ParseCertificates. Returns ErrInvalid for an empty path or
// invalid PEM content, or regfile sentinel errors on file read failures.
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

// ParseCertificates strictly decodes all CERTIFICATE PEM blocks in data.
// Non-CERTIFICATE well-formed PEM blocks (such as private keys) are skipped;
// untrimmed block types, PEM headers, unparsable certificates, empty results,
// or unbalanced BEGIN/END boundary lines return ErrInvalid.
func ParseCertificates(data []byte) ([]*x509.Certificate, error) {
	var certs []*x509.Certificate
	decodedBlocks := 0
	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		decodedBlocks++
		if strings.TrimSpace(block.Type) != block.Type {
			return nil, ErrInvalid
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		if len(block.Headers) != 0 {
			return nil, ErrInvalid
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, ErrInvalid
		}
		certs = append(certs, cert)
	}
	if len(certs) == 0 || pemBoundaryCount(data) != 2*decodedBlocks {
		return nil, ErrInvalid
	}
	return certs, nil
}

func pemBoundaryCount(data []byte) int {
	boundaries := 0
	for line := range bytes.Lines(data) {
		line = bytes.TrimSpace(line)
		if !bytes.HasPrefix(line, []byte("-")) {
			continue
		}
		fields := bytes.Fields(bytes.TrimLeft(line, "-"))
		if len(fields) > 0 && (string(fields[0]) == "BEGIN" || string(fields[0]) == "END") {
			boundaries++
		}
	}
	return boundaries
}
