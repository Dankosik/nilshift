package tlskeypair_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/service/tlskeypair"
)

func TestLoadReportsFirstFailureAndReadsReplacedFiles(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "private-cert.pem")
	keyFile := filepath.Join(dir, "private-key.pem")
	component := configerr.New("transport")
	checkFailure := func(want string) {
		t.Helper()
		pair, err := tlskeypair.Load(certFile, keyFile, x509.ExtKeyUsageServerAuth, component)
		if pair.PrivateKey != nil || len(pair.Certificate) != 0 || !errors.Is(err, component) || !errors.Is(err, configerr.ErrInvalid) || err.Error() != want {
			t.Fatalf("Load returned a partial pair or unexpected error %v, want %q", err, want)
		}
	}
	checkFailure("configuration_invalid component=transport field=CertFile reason=unreadable")
	if err := os.WriteFile(certFile, []byte("private-invalid-certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkFailure("configuration_invalid component=transport field=KeyFile reason=unreadable")

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600); err != nil {
		t.Fatal(err)
	}
	checkFailure("configuration_invalid component=transport field=CertFile/KeyFile reason=invalid")

	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	pair, err := tlskeypair.Load(certFile, keyFile, x509.ExtKeyUsageServerAuth, component)
	if err != nil || pair.PrivateKey == nil || len(pair.Certificate) != 1 || !bytes.Equal(pair.Certificate[0], der) {
		t.Fatalf("Load did not return the replacement pair: %v", err)
	}
	bundle := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	bundle = append(bundle, bundle...)
	if err := os.WriteFile(certFile, bundle, 0o600); err != nil {
		t.Fatal(err)
	}
	if pair, err := tlskeypair.Load(certFile, keyFile, x509.ExtKeyUsageServerAuth, component); err != nil || len(pair.Certificate) != 2 {
		t.Fatalf("valid bundle: %v", err)
	}
	damaged := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der[:3]})
	if err := os.WriteFile(certFile, append(bundle, damaged...), 0o600); err != nil {
		t.Fatal(err)
	}
	checkFailure("configuration_invalid component=transport field=CertFile reason=invalid")
	if err := os.WriteFile(certFile, append(bundle, []byte("-----BEGIN CERTIFICATE-----\nbroken!\n-----END CERTIFICATE-----\n")...), 0o600); err != nil {
		t.Fatal(err)
	}
	checkFailure("configuration_invalid component=transport field=CertFile reason=invalid")
	if err := os.Truncate(keyFile, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	checkFailure("configuration_invalid component=transport field=KeyFile reason=too_large")
	if _, err := tlskeypair.Load(certFile, keyFile, x509.ExtKeyUsageServerAuth, component); !errors.Is(err, regfile.ErrTooLarge) {
		t.Errorf("missing key size cause: %v", err)
	}
	if _, err := tlskeypair.Load(dir, keyFile, x509.ExtKeyUsageServerAuth, component); !errors.Is(err, regfile.ErrNotRegular) {
		t.Errorf("missing certificate type cause: %v", err)
	}
}

func TestLoadChecksValidityWindowAndKeyUsage(t *testing.T) {
	t.Parallel()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	now := time.Now()
	unknownOID := []asn1.ObjectIdentifier{{1, 3, 6, 1, 4, 1, 32473, 1}}
	component := configerr.New("transport")

	for _, tc := range []struct {
		name       string
		notBefore  time.Time
		notAfter   time.Time
		eku        []x509.ExtKeyUsage
		unknownEKU []asn1.ObjectIdentifier
		accept     bool
	}{
		{"valid_no_eku", now.Add(-time.Hour), now.Add(time.Hour), nil, nil, true},
		{"valid_server_eku", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, nil, true},
		{"valid_any_eku", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageAny}, unknownOID, true},
		{"expired", now.Add(-2 * time.Hour), now.Add(-time.Hour), nil, nil, false},
		{"not_yet_valid", now.Add(time.Hour), now.Add(2 * time.Hour), nil, nil, false},
		{"wrong_eku", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, nil, false},
		{"unknown_eku_only", now.Add(-time.Hour), now.Add(time.Hour), nil, unknownOID, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			certFile := filepath.Join(dir, "cert.pem")
			keyFile := filepath.Join(dir, "key.pem")
			tmpl := &x509.Certificate{
				SerialNumber:       big.NewInt(1),
				NotBefore:          tc.notBefore,
				NotAfter:           tc.notAfter,
				ExtKeyUsage:        tc.eku,
				UnknownExtKeyUsage: tc.unknownEKU,
			}
			der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
				t.Fatal(err)
			}
			pair, err := tlskeypair.Load(certFile, keyFile, x509.ExtKeyUsageServerAuth, component)
			if (err == nil) != tc.accept {
				t.Fatalf("Load(%s) = %v, want accept=%t", tc.name, err, tc.accept)
			}
			if !tc.accept {
				d, ok := configerr.Details(err)
				if !ok || d.Component != "transport" || d.Field != "CertFile" || d.Reason != "invalid" || pair.PrivateKey != nil {
					t.Fatalf("Load(%s) unexpected failure: err=%v detail=%+v", tc.name, err, d)
				}
			}
		})
	}
}
