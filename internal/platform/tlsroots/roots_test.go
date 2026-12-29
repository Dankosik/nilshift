package tlsroots_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/tlsroots"
)

func TestLoadFileRejectsPartiallyDamagedBundle(t *testing.T) {
	_, valid := testCertPEM(t, 1, true)
	damaged := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte{0x30, 4, 2}})
	file := filepath.Join(t.TempDir(), "roots.pem")
	withHeader := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Headers: map[string]string{"Label": "next"}, Bytes: []byte{0}})
	for _, bundle := range [][]byte{append(bytes.Clone(valid), damaged...), append(damaged, valid...), append(valid, withHeader...)} {
		if err := os.WriteFile(file, bundle, 0o600); err != nil {
			t.Fatal(err)
		}
		if roots, err := tlsroots.LoadFile(file); roots != nil || !errors.Is(err, tlsroots.ErrInvalid) {
			t.Errorf("accepted partially damaged CA bundle: %v", err)
		}
	}
}

func testCertPEM(t *testing.T, serial int64, isCA bool) (*x509.Certificate, []byte) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		IsCA:                  isCA,
		BasicConstraintsValid: isCA,
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestLoadFileAcceptsPEMBundles(t *testing.T) {
	ca1, pem1 := testCertPEM(t, 1, true)
	ca2, pem2 := testCertPEM(t, 2, true)
	leaf, leafPEM := testCertPEM(t, 3, false)

	dir := t.TempDir()
	single := filepath.Join(dir, "ca 1.pem")
	if err := os.WriteFile(single, pem1, 0o600); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(dir, "bundle.pem")
	if err := os.WriteFile(bundle, append(bytes.Clone(pem1), pem2...), 0o600); err != nil {
		t.Fatal(err)
	}
	selfSigned := filepath.Join(dir, "leaf.pem")
	if err := os.WriteFile(selfSigned, leafPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	large := filepath.Join(dir, "large.pem")
	padded := append(bytes.Repeat([]byte("# comment\n"), 110000), []byte("-----\n- next root\n")...)
	padded = append(padded, pem2...)
	if err := os.WriteFile(large, append(bytes.Clone(pem1), padded...), 0o600); err != nil {
		t.Fatal(err)
	}
	mixed := filepath.Join(dir, "mixed.pem")
	other := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: ca1.RawSubjectPublicKeyInfo})
	if err := os.WriteFile(mixed, append(other, pem1...), 0o600); err != nil {
		t.Fatal(err)
	}

	wantSingle := x509.NewCertPool()
	wantSingle.AddCert(ca1)
	wantBundle := x509.NewCertPool()
	wantBundle.AddCert(ca1)
	wantBundle.AddCert(ca2)
	wantLeaf := x509.NewCertPool()
	wantLeaf.AddCert(leaf)

	for _, tc := range []struct {
		name string
		path string
		want *x509.CertPool
	}{
		{"single", single, wantSingle},
		{"bundle", bundle, wantBundle},
		{"self_signed", selfSigned, wantLeaf},
		{"long_bundle", large, wantBundle},
		{"unrelated_pem", mixed, wantSingle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tlsroots.LoadFile(tc.path)
			if err != nil {
				t.Fatalf("LoadFile(%s) = %v", tc.name, err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("LoadFile(%s) returned unexpected cert pool", tc.name)
			}
		})
	}
}

func TestLoadFileTreatsSystemAsAFileName(t *testing.T) {
	cert, certPEM := testCertPEM(t, 10, true)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "system"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	want := x509.NewCertPool()
	want.AddCert(cert)
	fromPath, err := tlsroots.Load("./system")
	if err != nil || !fromPath.Equal(want) {
		t.Fatalf("expected explicit path to select local certificate, got %v", err)
	}
	got, err := tlsroots.LoadFile("system")
	if err != nil || !got.Equal(want) {
		t.Fatalf("expected only the explicitly supplied certificate, got error %v", err)
	}
}

func TestLoadFileRejectsDamagedRotation(t *testing.T) {
	_, good := testCertPEM(t, 1, true)
	path := filepath.Join(t.TempDir(), "roots.pem")
	for _, bad := range []string{
		"-----BEGIN CERTIFICATE-----\nbroken!\n-----END CERTIFICATE-----\n",
		"-----BEGIN CERTIFICATE-----\nAQID\n",
		"-----BEGIN CERTIFICATE----\nAQID\n-----END CERTIFICATE-----\n",
		"-----BEGIN CERTIFICATE----\nAQID\n-----END CERTIFICATE----\n",
		"-----BEGIN\tCERTIFICATE-----\nAQID\n-----END\tCERTIFICATE-----\n",
		"  -----BEGIN CERTIFICATE-----\nAQID\n  -----END CERTIFICATE-----\n",
	} {
		if err := os.WriteFile(path, bytes.Join([][]byte{good, []byte(bad), good}, nil), 0o600); err != nil {
			t.Fatal(err)
		}
		if pool, err := tlsroots.LoadFile(path); pool != nil || !errors.Is(err, tlsroots.ErrInvalid) {
			t.Errorf("accepted partial trust with %q: %v", bad, err)
		}
	}
	for _, tail := range []string{"-----BEGIN", "-----BEGIN CERTIF"} {
		if err := os.WriteFile(path, append(good, tail...), 0o600); err != nil {
			t.Fatal(err)
		}
		if pool, err := tlsroots.LoadFile(path); pool != nil || !errors.Is(err, tlsroots.ErrInvalid) {
			t.Errorf("accepted truncated PEM boundary %q: %v", tail, err)
		}
	}
}

func TestEmptySystemTrust(t *testing.T) {
	if os.Getenv("TEST_EMPTY_SYSTEM_TRUST") == "1" {
		if pool, err := tlsroots.Load(tlsroots.System); pool != nil || err == nil {
			t.Fatalf("empty system trust accepted: %v", err)
		}
		return
	}
	file := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEmptySystemTrust$")
	cmd.Env = append(os.Environ(), "TEST_EMPTY_SYSTEM_TRUST=1", "SSL_CERT_FILE="+file, "SSL_CERT_DIR="+t.TempDir())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("system pool check: %v\n%s", err, out)
	}
}

func TestLoadFileReportsBundleSizeLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "oversized-ca.pem")
	if err := os.WriteFile(path, make([]byte, (4<<20)+1), 0o600); err != nil {
		t.Fatal(err)
	}
	pool, err := tlsroots.LoadFile(path)
	if pool != nil || !errors.Is(err, regfile.ErrTooLarge) || strings.Contains(err.Error(), path) {
		t.Fatalf("expected a redacted size limit and no pool, got %v and %v", pool, err)
	}
}

func TestLoadFileRejectsInvalidFilesWithoutDisclosure(t *testing.T) {
	const canary = "tlsrootsCanaryValue991"
	dir := t.TempDir()

	write := func(name string, data []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})

	cases := []struct {
		name string
		path string
		want error
	}{
		{"empty_path", "", tlsroots.ErrInvalid},
		{"directory", dir, regfile.ErrNotRegular},
		{"empty", write("empty_"+canary, nil), tlsroots.ErrInvalid},
		{"garbage", write("bad_"+canary, []byte("not pem "+canary)), tlsroots.ErrInvalid},
		{"private_key_pem", write("key_"+canary, keyPEM), tlsroots.ErrInvalid},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool, err := tlsroots.LoadFile(tc.path)
			if pool != nil || !errors.Is(err, tc.want) {
				t.Fatalf("LoadFile(%s) = (%v, %v), want (nil, %v)", tc.name, pool, err, tc.want)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
				t.Fatalf("error disclosed path or content: %q", err.Error())
			}
		})
	}
}

func TestLoadSystemUsesHostPoolNotLocalFile(t *testing.T) {
	cert, certPEM := testCertPEM(t, 20, true)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "system"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)

	got, err := tlsroots.Load("system")
	if err != nil {
		t.Fatalf("Load(\"system\") error = %v", err)
	}
	if got == nil {
		t.Fatal("Load(\"system\") returned nil pool with nil error")
	}

	wantSystem, err := x509.SystemCertPool()
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(wantSystem) {
		t.Fatal("Load(\"system\") did not return the host system cert pool")
	}

	localOnly := x509.NewCertPool()
	localOnly.AddCert(cert)
	if got.Equal(localOnly) {
		t.Fatal("Load(\"system\") loaded local file named \"system\" instead of host pool")
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: got}); err == nil {
		t.Fatal("Load(\"system\") unexpectedly trusted local test CA")
	}
}

func TestLoadRequiresExactSystemName(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, source := range []string{"SYSTEM", " system "} {
		if pool, err := tlsroots.Load(source); pool != nil || !errors.Is(err, regfile.ErrRead) {
			t.Fatalf("expected file lookup for %q, got %v", source, err)
		}
	}
}
