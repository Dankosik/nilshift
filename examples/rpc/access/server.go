package rpcaccess

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/service"
)

type Grant uint8

const (
	ServiceOnly Grant = iota + 1
	RequiresUser
)

type Profile struct {
	ClientDNS         string
	CheckHealth       bool
	GetRate           Grant
	Trust             *identity.Trust
	Audience          string
	DelegatorClientID string
}

func NewServer(c service.Server, tls peer.TLS, profile Profile, rates ratesv1.RatesServiceServer) (*peer.Server, error) {
	if rates == nil {
		return nil, errors.New("rates service implementation is required")
	}
	register := func(g *grpc.Server) { ratesv1.RegisterRatesServiceServer(g, rates) }
	const method = ratesv1.RatesService_GetRate_FullMethodName
	if profile.GetRate != RequiresUser {
		if !profile.CheckHealth || profile.DelegatorClientID != "" {
			return nil, errors.New("service access requires workload health checks and no delegator")
		}
		methods := []string{health.Health_Check_FullMethodName}
		if profile.GetRate == ServiceOnly {
			methods = []string{method}
		} else if profile.GetRate != 0 {
			return nil, errors.New("invalid rates service policy")
		}
		return peer.NewServiceServer(c, tls, []string{profile.ClientDNS}, methods, register)
	}
	guard, err := delegation.NewServer(profile.Trust, delegation.ServerConfig{
		Audience: profile.Audience,
		Scopes:   map[string][]string{method: {"rates.read"}},
		Peers: map[string]delegation.PeerPolicy{
			profile.ClientDNS: {ClientID: profile.DelegatorClientID, Methods: []string{method}, CheckHealth: profile.CheckHealth},
		},
	})
	if err != nil {
		return nil, err
	}
	return peer.NewTLSServer(c, tls, guard.AllowedPeers(), register, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(func(ctx context.Context) bool {
		return guard.Ready(ctx) == nil
	}))
}
