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
		if profile.DelegatorClientID != "" || (profile.GetRate != 0 && profile.GetRate != ServiceOnly) {
			return nil, errors.New("invalid rates service policy")
		}
		var methods []string
		if profile.CheckHealth {
			methods = append(methods, health.Health_Check_FullMethodName)
		}
		if profile.GetRate == ServiceOnly {
			methods = append(methods, method)
		}
		return peer.NewServiceServer(c, tls, []string{profile.ClientDNS}, methods, register)
	}
	guard, err := delegation.NewServer(profile.Trust, delegation.ServerConfig{
		Audience: profile.Audience,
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
