// Package tlskeypair provides a Layer 1 fail-closed loader for PEM-encoded TLS
// certificate and private key pairs.
package tlskeypair

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"slices"
	"time"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/service/tlsroots"
)

const maxFileBytes int64 = 4 << 20

// Load reads certFile and keyFile as regular files up to 4 MiB each, validates
// the PEM certificates strictly via tlsroots.ParseCertificates, verifies that
// the leaf certificate is valid at the current time, and checks that extended
// key usages (when present on the leaf) permit usage or x509.ExtKeyUsageAny.
// All failures are classified under component as configerr.ErrInvalid errors.
func Load(certFile, keyFile string, usage x509.ExtKeyUsage, component configerr.ComponentError) (tls.Certificate, error) {
	cert, err := regfile.Read(certFile, maxFileBytes)
	if err != nil {
		return tls.Certificate{}, component.File("CertFile", err, nil)
	}
	key, err := regfile.Read(keyFile, maxFileBytes)
	if err != nil {
		return tls.Certificate{}, component.File("KeyFile", err, nil)
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return tls.Certificate{}, component.Field("CertFile/KeyFile", configerr.Invalid)
	}
	if _, err := tlsroots.ParseCertificates(cert); err != nil {
		return tls.Certificate{}, component.Field("CertFile", configerr.Invalid)
	}
	leaf, now := pair.Leaf, time.Now()
	if leaf == nil || now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return tls.Certificate{}, component.Field("CertFile", configerr.Invalid)
	}
	if !validKeyUsage(leaf, usage) {
		return tls.Certificate{}, fmt.Errorf("invalid certificate key usage: %w", component.Field("CertFile", configerr.Invalid))
	}
	return pair, nil
}

func validKeyUsage(leaf *x509.Certificate, required x509.ExtKeyUsage) bool {
	if len(leaf.ExtKeyUsage) == 0 && len(leaf.UnknownExtKeyUsage) == 0 {
		return true
	}
	return slices.Contains(leaf.ExtKeyUsage, required) || slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny)
}
