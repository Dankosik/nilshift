package unary

import (
	"context"
	"errors"
	"net/http"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/bearerhttp"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peerclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type ExchangeConfig struct {
	ClientID         string
	ClientSecretFile string
	Timeout          time.Duration
	MaxBytes         int64
	Targets          map[string]delegation.Target
}

type Portal[C any] struct {
	ServiceName    string
	StartupTimeout time.Duration
	Scope          string
	Writes         budget.Write
	NewClient      func(grpc.ClientConnInterface) C
	Mount          func(*http.ServeMux, *Target[C], int64)
}

func (p Portal[C]) Run(ctx context.Context, c bearerhttp.Config, exchange ExchangeConfig, d Destination) error {
	if p.Mount == nil || p.NewClient == nil {
		return configerr.ErrAssembly
	}
	if err := p.Writes.ValidatePortalTimeout(c.Server.TimeoutMillis); err != nil {
		return err
	}
	if err := p.Writes.ValidateTimeout(d.Peer.TimeoutMillis); err != nil {
		return err
	}
	if err := d.Peer.ValidateServer(c.Server); err != nil {
		return err
	}
	if exchange.ClientSecretFile == "" {
		return identity.ErrConfig.Field("ClientSecretFile", configerr.Required)
	}
	secret, err := secretfile.Read(exchange.ClientSecretFile)
	if err != nil {
		return identity.ErrConfig.Field("ClientSecretFile", configerr.FileReason(err, secretfile.ErrInvalid))
	}
	d.Caller = service.Caller{ListenOn: c.Server.ListenOn, MaxBytes: c.Server.MaxBytes, TimeoutMillis: c.Server.TimeoutMillis}
	d.MinimumTimeout = p.Writes.Reserve()
	return bearerhttp.Run(ctx, p.ServiceName, p.StartupTimeout, p.Scope, c, func(mux *http.ServeMux, life *proc.Scope, trust *identity.Trust) error {
		ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
			ClientID: exchange.ClientID, ClientSecret: secret, Timeout: exchange.Timeout,
			MaxBytes: exchange.MaxBytes, Targets: exchange.Targets,
		})
		if err != nil {
			return err
		}
		owner, err := Attach(life, ex, d, p.NewClient)
		if err != nil {
			return err
		}
		p.Mount(mux, owner, c.Server.MaxBytes)
		return nil
	})
}

func Attach[C any](life *proc.Scope, ex *delegation.Exchanger, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], error) {
	target, conn, err := Open(ex, d, newClient)
	if err != nil {
		return nil, err
	}
	if err := life.OnClose(func(context.Context) error { return conn.Close() }); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	if err := life.Require(peerclient.Health(conn)); err != nil {
		return nil, err
	}
	return target, nil
}

func Policy(scopes ...string) *web.ActorPolicy[[]string] {
	return &web.ActorPolicy[[]string]{
		Scopes: scopes,
		Authorize: func(ctx context.Context) ([]string, error) {
			caller, ok := identity.Caller(ctx)
			if !ok {
				return nil, web.StatusError(http.StatusInternalServerError)
			}
			if !caller.HasAllScopes(scopes) {
				return nil, web.StatusError(http.StatusForbidden)
			}
			return scopes, nil
		},
		Problem: func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) },
	}
}

func OwnerCode(ctx context.Context, err error) codes.Code {
	failure, ok := errors.AsType[*CallError](err)
	if !ok || failure.Stage != RPC || errors.Is(ctx.Err(), context.Canceled) {
		return codes.Unknown
	}
	return status.Code(err)
}
