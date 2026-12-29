package tlskeypair

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"slices"
	"time"

	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/tlsroots"
)

func Load(certFile, keyFile string, usage x509.ExtKeyUsage, component configerr.ComponentError) (tls.Certificate, error) {
	const maxFileBytes = 4 << 20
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
	if (len(leaf.ExtKeyUsage) != 0 || len(leaf.UnknownExtKeyUsage) != 0) &&
		!slices.Contains(leaf.ExtKeyUsage, usage) && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return tls.Certificate{}, fmt.Errorf("invalid certificate key usage: %w", component.Field("CertFile", configerr.Invalid))
	}
	return pair, nil
}
