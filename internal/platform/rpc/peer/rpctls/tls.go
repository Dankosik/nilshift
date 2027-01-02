// Package rpctls builds mutual TLS 1.3 gRPC transport credentials and verifies
// exact peer DNS Subject Alternative Name (SAN) identities.
package rpctls

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc/credentials"
	grpcpeer "google.golang.org/grpc/peer"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
	"example.com/backend/internal/platform/service/tlskeypair"
	"example.com/backend/internal/platform/service/tlsroots"
)

// ErrConfig identifies invalid RPC TLS or peer allowlist configuration.
var ErrConfig = configerr.New("rpc")

// TLS configures PEM file paths for mutual TLS 1.3 authentication.
type TLS struct {
	// CAFile is the path to an explicit PEM CA bundle containing at least one
	// currently valid cert-signing CA. System roots are rejected.
	CAFile string `json:"CAFile" yaml:"CAFile"`
	// CertFile is the path to the leaf certificate PEM. It must include at least
	// one valid DNS SAN and the extended key usage matching the role.
	CertFile string `json:"CertFile" yaml:"CertFile"`
	// KeyFile is the path to the private key PEM paired with CertFile.
	KeyFile string `json:"KeyFile" yaml:"KeyFile"`
}

func isSigningCA(cert *x509.Certificate) bool {
	return cert.IsCA && (cert.KeyUsage == 0 || cert.KeyUsage&x509.KeyUsageCertSign != 0)
}

func isValidAt(cert *x509.Certificate, now time.Time) bool {
	return !now.Before(cert.NotBefore) && !now.After(cert.NotAfter)
}

func trustBundle(certs []*x509.Certificate, now time.Time) *x509.CertPool {
	roots := x509.NewCertPool()
	hasCurrent := false
	for _, cert := range certs {
		if !isSigningCA(cert) {
			continue
		}
		roots.AddCert(cert)
		if isValidAt(cert, now) {
			hasCurrent = true
		}
	}
	if !hasCurrent {
		return nil
	}
	return roots
}

// PeerSet is an immutable allowlist of explicit peer DNS names used to verify
// TLS 1.3 peer certificates. The zero value rejects all peers.
type PeerSet struct {
	names []string
}

// NewPeerSet validates and freezes a non-empty, duplicate-free slice of peer
// DNS names.
func NewPeerSet(names []string) (*PeerSet, error) {
	peers, err := NormalizePeers(names)
	if err != nil {
		return nil, err
	}
	return &PeerSet{names: peers}, nil
}

// NormalizePeers validates that names is a non-empty slice of unique explicit
// DNS names and returns a sorted copy.
func NormalizePeers(names []string) ([]string, error) {
	if len(names) == 0 {
		return nil, fmt.Errorf("RPC requires at least one explicit peer DNS name: %w", ErrConfig.Field("AllowedPeers", configerr.Required))
	}
	for _, name := range names {
		if !endpoint.ValidDNSName(name) {
			return nil, fmt.Errorf("RPC requires an explicit peer DNS name: %w", ErrConfig.Field("AllowedPeers", configerr.Invalid))
		}
	}
	peers := slices.Clone(names)
	slices.Sort(peers)
	if len(slices.Compact(peers)) != len(names) {
		return nil, fmt.Errorf("RPC peer DNS names must be unique: %w", ErrConfig.Field("AllowedPeers", configerr.Conflict))
	}
	return peers, nil
}

// Match verifies that state negotiated TLS 1.3 and that the verified leaf
// certificate's DNS SANs match exactly one allowed name in p. Zero matches or
// certificates matching multiple distinct allowed names are rejected.
func (p PeerSet) Match(state tls.ConnectionState) (string, bool) {
	if len(p.names) == 0 || state.Version != tls.VersionTLS13 ||
		len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return "", false
	}
	leaf := state.VerifiedChains[0][0]
	var matched string
	for _, san := range leaf.DNSNames {
		if !slices.Contains(p.names, san) {
			continue
		}
		if matched != "" && matched != san {
			return "", false
		}
		matched = san
	}
	return matched, matched != ""
}

// MatchRPC extracts the gRPC peer's TLS state from ctx and verifies it with
// [PeerSet.Match].
func (p PeerSet) MatchRPC(ctx context.Context) (string, bool) {
	remote, ok := grpcpeer.FromContext(ctx)
	if !ok {
		return "", false
	}
	info, ok := remote.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return "", false
	}
	return p.Match(info.State)
}

// ClientCredentials returns mutual TLS 1.3 client credentials requiring the
// server's verified leaf certificate to match serverName exactly.
func (f TLS) ClientCredentials(serverName string) (credentials.TransportCredentials, error) {
	if !endpoint.ValidDNSName(serverName) {
		return nil, fmt.Errorf("RPC requires an explicit peer DNS name: %w", ErrConfig.Field("ServerName", configerr.Invalid))
	}
	server := PeerSet{names: []string{serverName}}
	cfg, roots, err := f.baseConfig(server, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	cfg.ServerName = serverName
	cfg.RootCAs = roots
	return credentials.NewTLS(cfg), nil
}

// ServerCredentials returns mutual TLS 1.3 server credentials requiring client
// certificates whose DNS SANs match exactly one name in allowedPeers.
func (f TLS) ServerCredentials(allowedPeers []string) (credentials.TransportCredentials, error) {
	peers, err := NewPeerSet(allowedPeers)
	if err != nil {
		return nil, err
	}
	return peers.ServerCredentials(f)
}

// ServerCredentials returns mutual TLS 1.3 server credentials requiring verified
// client certificates whose DNS SANs match exactly one name in p.
func (p PeerSet) ServerCredentials(f TLS) (credentials.TransportCredentials, error) {
	if len(p.names) == 0 {
		return nil, ErrConfig.Field("AllowedPeers", configerr.Required)
	}
	cfg, roots, err := f.baseConfig(p, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return nil, err
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.ClientCAs = roots
	return credentials.NewTLS(cfg), nil
}

func (f TLS) baseConfig(peers PeerSet, usage x509.ExtKeyUsage) (*tls.Config, *x509.CertPool, error) {
	if f.CAFile == tlsroots.System {
		return nil, nil, fmt.Errorf("RPC requires an explicit CA file: %w", ErrConfig.Field("CAFile", configerr.Unsupported))
	}
	ca, err := tlsroots.ReadCertificates(f.CAFile)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid RPC trust bundle: %w", ErrConfig.File("CAFile", err, tlsroots.ErrInvalid))
	}
	roots := trustBundle(ca, time.Now())
	if roots == nil {
		return nil, nil, fmt.Errorf("invalid RPC trust bundle: %w", ErrConfig.Field("CAFile", configerr.Invalid))
	}
	pair, err := tlskeypair.Load(f.CertFile, f.KeyFile, usage, ErrConfig)
	if err != nil {
		return nil, nil, err
	}
	if !slices.ContainsFunc(pair.Leaf.DNSNames, endpoint.ValidDNSName) {
		return nil, nil, fmt.Errorf("RPC identity requires an explicit DNS name: %w", ErrConfig.Field("CertFile", configerr.Invalid))
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pair},
		VerifyConnection: func(state tls.ConnectionState) error {
			if _, ok := peers.Match(state); !ok {
				return errors.New("unauthorized RPC identity")
			}
			return nil
		},
	}
	return cfg, roots, nil
}
