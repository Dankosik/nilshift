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
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/service/tlsroots"
)

func TestLoadFileRejectsPartiallyDamagedBundle(t *testing.T) {
	t.Parallel()

	cert, valid := testCertPEM(t, 1, true)
	damaged := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte{0x30, 4, 2}})
	padded := pem.EncodeToMemory(&pem.Block{Type: " CERTIFICATE", Bytes: cert.Raw})
	withHeader := pem.EncodeToMemory(&pem.Block{
		Type:    "CERTIFICATE",
		Headers: map[string]string{"Label": "next"},
		Bytes:   cert.Raw,
	})
	for _, tc := range []struct {
		name   string
		bundle []byte
	}{
		{"damaged_last", slices.Concat(valid, damaged)},
		{"damaged_first", slices.Concat(damaged, valid)},
		{"padded_label", slices.Concat(valid, padded)},
		{"pem_header", slices.Concat(valid, withHeader)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			file := filepath.Join(t.TempDir(), "roots.pem")
			if err := os.WriteFile(file, tc.bundle, 0o600); err != nil {
				t.Fatal(err)
			}
			if roots, err := tlsroots.LoadFile(file); roots != nil || !errors.Is(err, tlsroots.ErrInvalid) {
				t.Errorf("LoadFile(%s) = (roots:%t, %v), want (false, ErrInvalid)", tc.name, roots != nil, err)
			}
		})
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
	t.Parallel()

	ca1, pem1 := testCertPEM(t, 1, true)
	ca2, pem2 := testCertPEM(t, 2, true)
	leaf, leafPEM := testCertPEM(t, 3, false)

	padding := bytes.Repeat([]byte("# comment\n"), 110000)
	other := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: ca1.RawSubjectPublicKeyInfo})

	wantSingle := x509.NewCertPool()
	wantSingle.AddCert(ca1)
	wantBundle := x509.NewCertPool()
	wantBundle.AddCert(ca1)
	wantBundle.AddCert(ca2)
	wantLeaf := x509.NewCertPool()
	wantLeaf.AddCert(leaf)

	for _, tc := range []struct {
		name   string
		bundle []byte
		want   *x509.CertPool
	}{
		{"single", pem1, wantSingle},
		{"bundle", slices.Concat(pem1, pem2), wantBundle},
		{"self_signed", leafPEM, wantLeaf},
		{"long_bundle", slices.Concat(pem1, padding, []byte("-----\n- next root\nBEGIN comment\n\n"), pem2), wantBundle},
		{"unrelated_pem", slices.Concat(other, pem1), wantSingle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "ca roots.pem")
			if err := os.WriteFile(path, tc.bundle, 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := tlsroots.LoadFile(path)
			if err != nil {
				t.Fatalf("LoadFile(%s) = %v", tc.name, err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("LoadFile(%s) returned unexpected cert pool", tc.name)
			}
		})
	}
}

func TestSystemSourceSelection(t *testing.T) {
	cert, certPEM := testCertPEM(t, 10, true)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "system"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)

	local := x509.NewCertPool()
	local.AddCert(cert)
	fromPath, err := tlsroots.Load("./system")
	if err != nil || !fromPath.Equal(local) {
		t.Fatalf("expected explicit path to select local certificate, got %v", err)
	}
	fromFile, err := tlsroots.LoadFile("system")
	if err != nil || !fromFile.Equal(local) {
		t.Fatalf("expected LoadFile(\"system\") to select local certificate, got %v", err)
	}

	got, err := tlsroots.Load(tlsroots.System)
	if err != nil || got == nil {
		t.Fatalf("Load(\"system\") = (%v, %v)", got, err)
	}
	wantSystem, err := x509.SystemCertPool()
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(wantSystem) || got.Equal(local) {
		t.Fatal("Load(\"system\") did not return the host system cert pool")
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: got}); err == nil {
		t.Fatal("Load(\"system\") unexpectedly trusted local test CA")
	}

	t.Chdir(t.TempDir())
	for _, source := range []string{"SYSTEM", " system "} {
		if pool, err := tlsroots.Load(source); pool != nil || !errors.Is(err, regfile.ErrRead) {
			t.Fatalf("expected file lookup for %q, got %v", source, err)
		}
	}
}

func TestLoadFileRejectsDamagedRotation(t *testing.T) {
	t.Parallel()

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
		if err := os.WriteFile(path, slices.Concat(good, []byte(bad), good), 0o600); err != nil {
			t.Fatal(err)
		}
		if pool, err := tlsroots.LoadFile(path); pool != nil || !errors.Is(err, tlsroots.ErrInvalid) {
			t.Errorf("accepted partial trust with %q: %v", bad, err)
		}
	}
	for _, tail := range []string{"-----BEGIN", "-----BEGIN CERTIF"} {
		if err := os.WriteFile(path, slices.Concat(good, []byte(tail)), 0o600); err != nil {
			t.Fatal(err)
		}
		if pool, err := tlsroots.LoadFile(path); pool != nil || !errors.Is(err, tlsroots.ErrInvalid) {
			t.Errorf("accepted truncated PEM boundary %q: %v", tail, err)
		}
	}
}

func TestReadAndParseCertificates(t *testing.T) {
	t.Parallel()

	ca1, pem1 := testCertPEM(t, 11, true)
	ca2, pem2 := testCertPEM(t, 22, true)
	path := filepath.Join(t.TempDir(), "bundle.pem")
	if err := os.WriteFile(path, slices.Concat(pem1, pem2), 0o600); err != nil {
		t.Fatal(err)
	}

	certs, err := tlsroots.ReadCertificates(path)
	if err != nil {
		t.Fatalf("ReadCertificates() = %v", err)
	}
	if len(certs) != 2 || !certs[0].Equal(ca1) || !certs[1].Equal(ca2) {
		t.Fatalf("ReadCertificates() returned %d unexpected certificates", len(certs))
	}

	if got, err := tlsroots.ReadCertificates(""); got != nil || !errors.Is(err, tlsroots.ErrInvalid) {
		t.Fatalf("ReadCertificates(\"\") = (%v, %v), want (nil, ErrInvalid)", got, err)
	}
	if got, err := tlsroots.ParseCertificates(nil); got != nil || !errors.Is(err, tlsroots.ErrInvalid) {
		t.Fatalf("ParseCertificates(nil) = (%v, %v), want (nil, ErrInvalid)", got, err)
	}
}

func TestEmptySystemTrust(t *testing.T) {
	t.Parallel()

	if os.Getenv("TEST_EMPTY_SYSTEM_TRUST") == "1" {
		if pool, err := tlsroots.Load(tlsroots.System); pool != nil || !errors.Is(err, tlsroots.ErrInvalid) {
			t.Fatalf("empty system trust = (%v, %v), want (nil, ErrInvalid)", pool, err)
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

func TestLoadFileRejectsInvalidFilesWithoutDisclosure(t *testing.T) {
	t.Parallel()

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

	oversized := write("oversized_"+canary+".pem", nil)
	if err := os.Truncate(oversized, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte{1}})

	cases := []struct {
		name string
		path string
		want error
	}{
		{"empty_path", "", tlsroots.ErrInvalid},
		{"directory", dir, regfile.ErrNotRegular},
		{"oversized", oversized, regfile.ErrTooLarge},
		{"empty", write("empty_"+canary, nil), tlsroots.ErrInvalid},
		{"garbage", write("bad_"+canary, []byte("not pem "+canary)), tlsroots.ErrInvalid},
		{"private_key_pem", write("key_"+canary, keyPEM), tlsroots.ErrInvalid},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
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
