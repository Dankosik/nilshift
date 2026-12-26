package tlskeypair_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/tlskeypair"
)

func TestLoadReportsFirstFailureAndReadsReplacedFiles(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "private-cert.pem")
	keyFile := filepath.Join(dir, "private-key.pem")
	component := configerr.New("transport")
	checkFailure := func(want string) {
		t.Helper()
		pair, err := tlskeypair.Load(certFile, keyFile, component)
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

	template := &x509.Certificate{SerialNumber: big.NewInt(1)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	pair, err := tlskeypair.Load(certFile, keyFile, component)
	if err != nil || pair.PrivateKey == nil || len(pair.Certificate) != 1 || !bytes.Equal(pair.Certificate[0], der) {
		t.Fatalf("Load did not return the replacement pair: %v", err)
	}
	if err := os.Truncate(keyFile, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	checkFailure("configuration_invalid component=transport field=KeyFile reason=unreadable")
}
