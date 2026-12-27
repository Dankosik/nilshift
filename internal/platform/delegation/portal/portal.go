package portal

import (
	"context"
	"errors"
	"net/http"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/bearerhttp"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type ExchangeConfig struct {
	ClientID         string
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
		return delegation.ExchangerConfig{}, identity.ErrConfig.Field("ClientSecretFile", configerr.FileReason(err, secretfile.ErrInvalid))
	}
	return delegation.ExchangerConfig{
		ClientID: c.ClientID, ClientSecret: secret, Timeout: c.Timeout,
		MaxBytes: c.MaxBytes, Name: endpoint.Name, Audience: endpoint.Audience,
	}, nil
}

type Endpoint struct {
	Name       string
	Audience   string
	Peer       rpcclient.Target
	TLS        rpctls.TLS
	ServerName string
}

type Portal[C any] struct {
	ServiceName    string
	StartupTimeout time.Duration
	Writes         budget.Write
	NewClient      func(grpc.ClientConnInterface) C
	Routes         func(*unary.Target[C], int64) (func(web.RegisterRoute), map[string]web.RoutePolicy)
}

func (p Portal[C]) Run(ctx context.Context, c bearerhttp.Config, exchange ExchangeConfig, endpoint Endpoint) error {
	if p.Routes == nil || p.NewClient == nil {
		return configerr.ErrAssembly
	}
	if err := c.Server.Validate(); err != nil {
		return err
	}
	if err := p.Writes.ValidateTimeout(endpoint.Peer.TimeoutMillis); err != nil {
		return err
	}
	caller := c.Server.Caller()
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
	return bearerhttp.Run(ctx, p.ServiceName, p.StartupTimeout, c, func(start context.Context, mux *http.ServeMux, life *proc.Scope, trust *identity.Trust) error {
		ex, err := delegation.NewExchanger(start, trust, exchangeConfig)
		if errors.Is(err, identity.ErrUnavailable) {
			return web.ErrTrust
		}
		if err != nil {
			return err
		}
		owner, err := unary.Attach(life, ex, destination, p.NewClient)
		if err != nil {
			return err
		}
		register, policies := p.Routes(owner, c.Server.MaxBytes)
		web.MustProtect(mux, register, policies)
		return nil
	})
}
