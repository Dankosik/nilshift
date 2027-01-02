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
	ClientID string
	// ClientSecretFile is the path to the secret file read at startup.
	ClientSecretFile string
	Timeout          time.Duration
	MaxBytes         int64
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
	Name       string
	Audience   string
	Peer       rpcclient.Target
	TLS        rpctls.TLS
	ServerName string
}

// Portal defines an isolated HTTP portal that forwards authenticated requests
// to a single owner service through a delegated [*unary.Target].
type Portal[C any] struct {
	ServiceName    string
	StartupTimeout time.Duration
	// Writes bounds the owner write budget and sets MinWriteBudget to
	// Writes.Reserve() on the delegated RPC target.
	Writes    budget.Write
	NewClient func(grpc.ClientConnInterface) C
	// Routes mounts HTTP handlers using the attached target and max body bytes.
	Routes func(*unary.Target[C], int64) web.Routes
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
	return bearerhttp.Run(ctx, opts, c, func(start context.Context, life *proc.Scope, trust *identity.Trust) (bearerhttp.API, error) {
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
