// Package portal runs an isolated, bearer-authenticated HTTP edge service that
// delegates all domain operations to a single owner service over mutual TLS
// unary RPC without direct database access.
package portal

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/delegation/unary"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerhttp"
)

// ExchangeConfig configures the portal's OAuth 2.0 client credentials and
// limits for RFC 8693 token exchange.
type ExchangeConfig struct {
	// ClientID is the portal's OAuth 2.0 client identifier.
	ClientID string `yaml:"ClientID"`
	// ClientSecretFile is the path to the secret file read at startup.
	ClientSecretFile string `yaml:"ClientSecretFile"`
	// Timeout bounds each outbound RFC 8693 token exchange request.
	Timeout time.Duration `yaml:"Timeout"`
	// MaxBytes caps the token exchange response body size in bytes.
	MaxBytes int64 `yaml:"MaxBytes"`
}

func (c ExchangeConfig) load(endpoint Endpoint) (delegation.ExchangerConfig, error) {
	if c.ClientSecretFile == "" {
		return delegation.ExchangerConfig{}, identity.ErrConfig.Field("ClientSecretFile", configerr.Required)
	}
	secret, err := secretfile.Read(c.ClientSecretFile)
	if err != nil {
		return delegation.ExchangerConfig{}, identity.ErrConfig.File("ClientSecretFile", err, secretfile.ErrInvalid)
	}
	return delegation.ExchangerConfig{
		ClientID: c.ClientID, ClientSecret: secret, Timeout: c.Timeout,
		MaxBytes: c.MaxBytes, Name: endpoint.Name, Audience: endpoint.Audience,
	}, nil
}

// Endpoint identifies the downstream owner gRPC service and delegated token
// audience called by a [Portal].
type Endpoint struct {
	// Name labels the owner peer in diagnostics and telemetry (lowercase ASCII
	// starting with a letter, up to 32 characters).
	Name string `yaml:"Name"`
	// Audience is the target RFC 8693 token audience for the owner service.
	Audience string `yaml:"Audience"`
	// Peer configures the owner's gRPC target address and call timeout.
	Peer rpcclient.Target `yaml:"Peer"`
	// TLS supplies the portal's mTLS CA bundle and client certificate/key paths.
	TLS rpctls.TLS `yaml:"TLS"`
	// ServerName is the expected lowercase DNS SAN of the owner gRPC server.
	ServerName string `yaml:"ServerName"`
}

// Config is the strict YAML configuration loaded by [Portal.Main].
type Config struct {
	// Config supplies HTTPS server, TLS, bearer identity, and optional telemetry settings.
	bearerhttp.Config `yaml:",inline"`
	// Exchange configures RFC 8693 client credentials and limits.
	Exchange ExchangeConfig `yaml:"Exchange"`
	// Endpoint identifies the downstream owner gRPC service and mTLS credentials.
	Endpoint Endpoint `yaml:"Endpoint"`
}

// Portal defines an isolated HTTP portal that forwards authenticated requests
// to a single owner service through a delegated [*unary.Target].
type Portal[C any] struct {
	// ServiceName identifies the executable in diagnostics and telemetry.
	ServiceName string
	// ConfigFile optionally sets the default YAML config path for [Portal.Main]
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	// StartupTimeout bounds startup assembly, trust discovery, and peer health checks.
	StartupTimeout time.Duration
	// Writes bounds the owner write budget and sets MinWriteBudget to
	// Writes.Reserve() on the delegated RPC target.
	Writes budget.Write
	// NewClient wraps the attached gRPC connection with a generated client stub.
	NewClient func(grpc.ClientConnInterface) C
	// Routes mounts HTTP handlers using the attached target and max body bytes.
	Routes func(*unary.Target[C], int64) web.Routes
}

// Main loads strict YAML [Config] (defaulting to p.ConfigFile when non-empty,
// overridable via -f), handles SIGINT/SIGTERM, and runs the portal via [Portal.Run].
func (p Portal[C]) Main() {
	httpassembly.Command(p.ServiceName, p.ConfigFile, func(ctx context.Context, c Config) error {
		return p.Run(ctx, c.Config, c.Exchange, c.Endpoint)
	})
}

// Run validates HTTP, write-budget, and peer settings, loads the exchange
// secret file, attaches the required delegated RPC target to the bearer HTTP
// runtime (mapping trust unavailability to [web.ErrTrust]), and serves until
// ctx is canceled.
func (p Portal[C]) Run(ctx context.Context, c bearerhttp.Config, exchange ExchangeConfig, endpoint Endpoint) error {
	if p.Routes == nil || p.NewClient == nil {
		return configerr.ErrAssembly
	}
	if err := c.Validate(); err != nil {
		return err
	}
	if err := p.Writes.ValidateTimeout(endpoint.Peer.TimeoutMillis); err != nil {
		return err
	}
	caller := c.Caller()
	if err := endpoint.Peer.ValidateCaller(caller); err != nil {
		return err
	}
	exchangeConfig, err := exchange.load(endpoint)
	if err != nil {
		return err
	}
	destination := unary.Destination{
		Caller:         caller,
		Peer:           endpoint.Peer,
		TLS:            endpoint.TLS,
		ServerName:     endpoint.ServerName,
		MinWriteBudget: p.Writes.Reserve(),
	}
	opts := bearerhttp.Options{ServiceName: p.ServiceName, StartupTimeout: p.StartupTimeout}
	return bearerhttp.Run(ctx, opts, c, func(start context.Context, _ bearerhttp.Config, life *proc.Scope, trust *identity.Trust) (bearerhttp.API, error) {
		owner, err := unary.Attach(start, life, trust, exchangeConfig, destination, p.NewClient)
		if errors.Is(err, identity.ErrUnavailable) {
			return bearerhttp.API{}, web.ErrTrust
		}
		if err != nil {
			return bearerhttp.API{}, err
		}
		return bearerhttp.API{Routes: []web.Routes{p.Routes(owner, c.MaxBytes)}}, nil
	})
}
