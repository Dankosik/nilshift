package rpctls

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc/credentials"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/tlsroots"
)

var ErrConfig = configerr.New("rpc")

const maxTLSFileBytes int64 = 4 << 20

type TLS struct {
	CAFile   string `json:"CAFile" yaml:"CAFile"`
	CertFile string `json:"CertFile" yaml:"CertFile"`
	KeyFile  string `json:"KeyFile" yaml:"KeyFile"`
}

func trustBundle(data []byte, now time.Time) *x509.CertPool {
	roots := x509.NewCertPool()
	current := false
	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !cert.IsCA || cert.KeyUsage != 0 && cert.KeyUsage&x509.KeyUsageCertSign == 0 {
			continue
		}
		roots.AddCert(cert)
		if !now.Before(cert.NotBefore) && !now.After(cert.NotAfter) {
			current = true
		}
	}
	if !current {
		return nil
	}
	return roots
}

type PeerSet struct {
	names []string
}

func NewPeerSet(names []string) (*PeerSet, error) {
	peers, err := NormalizePeers(names)
	if err != nil {
		return nil, err
	}
	return &PeerSet{names: peers}, nil
}

func (p PeerSet) Contains(name string) bool {
	return slices.Contains(p.names, name)
}

func (p PeerSet) Match(state tls.ConnectionState) (string, bool) {
	return MatchPeer(state, p.names)
}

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

func MatchPeer(state tls.ConnectionState, allowed []string) (string, bool) {
	if state.Version != tls.VersionTLS13 || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return "", false
	}
	var matched string
	for _, san := range state.VerifiedChains[0][0].DNSNames {
		if !slices.Contains(allowed, san) {
			continue
		}
		if matched != "" && matched != san {
			return "", false
		}
		matched = san
	}
	return matched, matched != ""
}

func (f TLS) ClientCredentials(serverName string) (credentials.TransportCredentials, error) {
	if !endpoint.ValidDNSName(serverName) {
		return nil, fmt.Errorf("RPC requires an explicit peer DNS name: %w", ErrConfig.Field("ServerName", configerr.Invalid))
	}
	cfg, roots, err := f.baseConfig([]string{serverName}, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	cfg.ServerName = serverName
	cfg.RootCAs = roots
	return credentials.NewTLS(cfg), nil
}

func (f TLS) ServerCredentials(allowedPeers []string) (credentials.TransportCredentials, error) {
	peers, err := NewPeerSet(allowedPeers)
	if err != nil {
		return nil, err
	}
	return peers.ServerCredentials(f)
}

func (p PeerSet) ServerCredentials(f TLS) (credentials.TransportCredentials, error) {
	if len(p.names) == 0 {
		return nil, ErrConfig.Field("AllowedPeers", configerr.Required)
	}
	cfg, roots, err := f.baseConfig(p.names, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return nil, err
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.ClientCAs = roots
	return credentials.NewTLS(cfg), nil
}

func (f TLS) baseConfig(peers []string, usage x509.ExtKeyUsage) (*tls.Config, *x509.CertPool, error) {
	if f.CAFile == tlsroots.System {
		return nil, nil, fmt.Errorf("RPC requires an explicit CA file: %w", ErrConfig.Field("CAFile", configerr.Unsupported))
	}
	ca, err := regfile.Read(f.CAFile, maxTLSFileBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read RPC CAFile: %w", ErrConfig.Field("CAFile", configerr.Unreadable))
	}
	now := time.Now()
	roots := trustBundle(ca, now)
	if roots == nil {
		return nil, nil, fmt.Errorf("invalid RPC trust bundle: %w", ErrConfig.Field("CAFile", configerr.Invalid))
	}
	certPEM, err := regfile.Read(f.CertFile, maxTLSFileBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read RPC CertFile: %w", ErrConfig.Field("CertFile", configerr.Unreadable))
	}
	keyPEM, err := regfile.Read(f.KeyFile, maxTLSFileBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read RPC KeyFile: %w", ErrConfig.Field("KeyFile", configerr.Unreadable))
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil || pair.Leaf == nil {
		return nil, nil, fmt.Errorf("invalid RPC key pair: %w", ErrConfig.Field("CertFile/KeyFile", configerr.Invalid))
	}
	if err := validateIdentity(pair.Leaf, usage, now); err != nil {
		return nil, nil, err
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pair},
		VerifyConnection: func(state tls.ConnectionState) error {
			if _, ok := MatchPeer(state, peers); !ok {
				return errors.New("unauthorized RPC identity")
			}
			return nil
		},
	}
	return cfg, roots, nil
}

func validateIdentity(leaf *x509.Certificate, usage x509.ExtKeyUsage, now time.Time) error {
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return fmt.Errorf("RPC identity is outside its validity period: %w", ErrConfig.Field("CertFile", configerr.Invalid))
	}
	if !slices.ContainsFunc(leaf.DNSNames, endpoint.ValidDNSName) {
		return fmt.Errorf("RPC identity requires an explicit DNS name: %w", ErrConfig.Field("CertFile", configerr.Invalid))
	}
	if len(leaf.ExtKeyUsage) == 0 && len(leaf.UnknownExtKeyUsage) == 0 {
		return nil
	}
	if slices.Contains(leaf.ExtKeyUsage, usage) || slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil
	}
	return fmt.Errorf("RPC identity does not permit the required extended key usage: %w", ErrConfig.Field("CertFile", configerr.Invalid))
}
