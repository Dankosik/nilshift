// Package peertest provides test helpers for generating disposable Ed25519
// mutual TLS certificates and running in-process gRPC servers.
package peertest

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/rpc/peer/rpctls"
)

// CertSpec describes a disposable test certificate written by [WritePKIToDir]
// or [WritePKI]. When IsCA is true a self-signed certificate is emitted without
// a separate key file; otherwise the certificate is signed by ca.pem.
type CertSpec struct {
	// Name is the base filename without extension (cannot be "ca" or a path).
	Name       string
	CommonName string
	SANs       []string
	IPs        []net.IP
	EKU        []x509.ExtKeyUsage
	UnknownEKU []asn1.ObjectIdentifier
	// KeyUsage defaults to [x509.KeyUsageDigitalSignature] when zero.
	KeyUsage x509.KeyUsage
	IsCA     bool
}

// WritePKIToDir generates a disposable CA ("ca.pem") and each specified
// certificate ("<Name>.pem", plus "<Name>.key" for leaf certs) inside dir,
// valid from now-1m through now+1h.
func WritePKIToDir(dir string, now time.Time, specs ...CertSpec) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	ca, caKey, err := writeCA(root, now)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, len(specs))
	for i, spec := range specs {
		if !validCertName(spec.Name) || seen[spec.Name] {
			return errors.New("invalid certificate name")
		}
		seen[spec.Name] = true
		if err := writeCert(root, now, int64(i)+2, spec, ca, caKey); err != nil {
			return err
		}
	}
	return nil
}

func writePEM(root *os.Root, name, kind string, data []byte) error {
	return root.WriteFile(name, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600)
}

func validCertName(name string) bool {
	return filepath.IsLocal(name) && filepath.Base(name) == name && name != "." && name != "ca"
}

func writeCA(root *os.Root, now time.Time) (*x509.Certificate, ed25519.PrivateKey, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	ca := &x509.Certificate{
		Subject:               pkix.Name{CommonName: "Disposable test CA"},
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		return nil, nil, err
	}
	if err := writePEM(root, "ca.pem", "CERTIFICATE", der); err != nil {
		return nil, nil, err
	}
	return ca, key, nil
}

func writeCert(root *os.Root, now time.Time, serial int64, spec CertSpec, ca *x509.Certificate, caKey ed25519.PrivateKey) error {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	ku := spec.KeyUsage
	if ku == 0 {
		ku = x509.KeyUsageDigitalSignature
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: spec.CommonName},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		DNSNames:              spec.SANs,
		IPAddresses:           spec.IPs,
		ExtKeyUsage:           spec.EKU,
		UnknownExtKeyUsage:    spec.UnknownEKU,
		KeyUsage:              ku,
		IsCA:                  spec.IsCA,
		BasicConstraintsValid: spec.IsCA,
	}
	parent, signer := ca, caKey
	if spec.IsCA {
		parent, signer = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
	if err != nil {
		return err
	}
	if err := writePEM(root, spec.Name+".pem", "CERTIFICATE", der); err != nil {
		return err
	}
	if spec.IsCA {
		return nil
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	return writePEM(root, spec.Name+".key", "PRIVATE KEY", keyDER)
}

// WritePKI generates a disposable PKI in a new temporary test directory via
// [WritePKIToDir] and fails t on error.
func WritePKI(t testing.TB, now time.Time, specs ...CertSpec) string {
	t.Helper()
	dir := t.TempDir()
	if err := WritePKIToDir(dir, now, specs...); err != nil {
		t.Fatal(err)
	}
	return dir
}

// WriteStandardPKI generates a disposable PKI containing a "server" leaf
// certificate for "server.test" (server auth) and one client-auth certificate
// per DNS name in clients.
func WriteStandardPKI(t testing.TB, now time.Time, clients ...string) string {
	t.Helper()
	specs := make([]CertSpec, 0, len(clients)+1)
	specs = append(specs, CertSpec{
		Name: "server",
		SANs: []string{"server.test"},
		EKU:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	for _, client := range clients {
		specs = append(specs, CertSpec{
			Name: client,
			SANs: []string{client},
			EKU:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		})
	}
	return WritePKI(t, now, specs...)
}

// TLSFiles returns an [rpctls.TLS] pointing to ca.pem, <name>.pem, and
// <name>.key in dir.
func TLSFiles(dir, name string) rpctls.TLS {
	return rpctls.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, name+".pem"),
		KeyFile:  filepath.Join(dir, name+".key"),
	}
}

// StartServer listens on an ephemeral 127.0.0.1 TCP port, starts a gRPC server
// registered by register, registers cleanup to stop it, and returns the bound
// host:port address.
func StartServer(t testing.TB, register func(*grpc.Server), opts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	ServeOn(t, lis, register, opts...)
	return addr
}

// ServeOn starts a gRPC server on lis and stops it during t.Cleanup, taking
// ownership of lis and closing it if startup fails.
func ServeOn(t testing.TB, lis net.Listener, register func(*grpc.Server), opts ...grpc.ServerOption) {
	t.Helper()
	started := false
	defer func() {
		if !started {
			_ = lis.Close()
		}
	}()
	srv := grpc.NewServer(opts...)
	if register != nil {
		register(srv)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(lis) }()
	started = true
	t.Cleanup(func() {
		srv.Stop()
		if err := <-stopped; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
}
