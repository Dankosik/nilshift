package delegatedrpc

import (
	"context"
	"errors"
	"maps"
	"slices"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/pgpeer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

type Config struct {
	Server   service.Server       `yaml:"Server"`
	TLS      peer.TLS             `yaml:"TLS"`
	Postgres postgres.Config      `yaml:"Postgres"`
	Trust    identity.TrustSource `yaml:"Trust"`
	Audience string               `yaml:"Audience"`
}

type Options struct {
	Name      string
	Writes    postgres.WriteBudget
	Peers     map[string]delegation.PeerPolicy
	Preflight pgpeer.Check
}

func Main(file string, opts Options, check pgpeer.Check, register pgpeer.Register) {
	pgpeer.MainConfig(file, opts.Name, func(ctx context.Context, cfg Config) error {
		return Run(ctx, cfg, opts, check, register)
	})
}

func Run(ctx context.Context, cfg Config, opts Options, check pgpeer.Check, register pgpeer.Register) error {
	if err := opts.Writes.ValidateTimeout(cfg.Server.TimeoutMillis); err != nil {
		return err
	}
	hasProbe, hasUser := false, false
	for _, policy := range opts.Peers {
		for method, grant := range policy.Methods {
			switch {
			case method == health.Health_Check_FullMethodName && grant == delegation.ServiceOnly:
				hasProbe = true
			case method != health.Health_Check_FullMethodName && grant == delegation.RequiresUser:
				hasUser = true
			default:
				return identity.ErrConfig.Field("Methods", configerr.Conflict)
			}
		}
	}
	if !hasProbe || !hasUser {
		return identity.ErrConfig.Field("Methods", configerr.Required)
	}
	c := pgpeer.Config{Postgres: cfg.Postgres, RPC: peerapi.Config{
		Server: cfg.Server, TLS: cfg.TLS, AllowedPeers: slices.Collect(maps.Keys(opts.Peers)),
	}}
	db := pgpeer.Options{Name: opts.Name, Open: postgres.NewPool, Preflight: opts.Preflight}
	return pgpeer.RunDelegated(ctx, c, db, check, register, func(_ context.Context, life *proc.Scope) (grpc.UnaryServerInterceptor, error) {
		trust, err := identity.OpenTrust(cfg.Trust)
		if err != nil {
			return nil, err
		}
		if err := life.OnClose(func(context.Context) error { trust.Close(); return nil }); err != nil {
			trust.Close()
			return nil, err
		}
		guard, err := delegation.NewServer(trust, delegation.ServerConfig{Audience: cfg.Audience, Peers: opts.Peers})
		if err != nil {
			return nil, err
		}
		return guard.UnaryServerInterceptor(), life.Require(func(ctx context.Context) error {
			err := guard.Ready(ctx)
			if errors.Is(err, identity.ErrUnavailable) {
				return errors.Join(pgpeer.ErrTrust, err)
			}
			return err
		})
	})
}
