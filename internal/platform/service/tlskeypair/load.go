package tlskeypair

import (
	"crypto/tls"
	"crypto/x509"
	"errors"

	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/service/configerr"
)

func Load(certFile, keyFile string, component configerr.ComponentError) (tls.Certificate, error) {
	const maxFileBytes = 4 << 20
	cert, err := regfile.Read(certFile, maxFileBytes)
	if err != nil {
		return tls.Certificate{}, configerr.Validation(errors.Join(component.Field("CertFile", configerr.Unreadable), err))
	}
	key, err := regfile.Read(keyFile, maxFileBytes)
	if err != nil {
		return tls.Certificate{}, configerr.Validation(errors.Join(component.Field("KeyFile", configerr.Unreadable), err))
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return tls.Certificate{}, component.Field("CertFile/KeyFile", configerr.Invalid)
	}
	for _, der := range pair.Certificate[1:] {
		if _, err := x509.ParseCertificate(der); err != nil {
			return tls.Certificate{}, component.Field("CertFile", configerr.Invalid)
		}
	}
	return pair, nil
}
