package delegation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

// PeerPolicy defines the delegated RPC permissions granted to one mTLS peer
// workload. A health-probe-only peer sets CheckHealth with empty ClientID and
// Methods.
type PeerPolicy struct {
	// ClientID is the unique OAuth client ID expected as the delegator (azp/act)
	// for delegated calls from this peer.
	ClientID string
	// Methods lists the unary gRPC full methods this peer may invoke with a
	// delegated user token.
	Methods []string
	// CheckHealth allows this peer to call grpc.health.v1.Health/Check without
	// a user bearer token.
	CheckHealth bool
}

// ServerConfig configures delegated RPC authorization for [NewServer].
type ServerConfig struct {
	// Audience is the required aud claim on all incoming delegated access tokens.
	Audience string
	// Peers maps exact mTLS peer DNS names to their workload policies.
	Peers map[string]PeerPolicy
	// Scopes maps each unary gRPC full method to the delegated scopes required
	// to invoke it.
	Scopes map[string][]string
}

// VerifiedCaller pairs the verified mTLS workload peer DNS identity with the
// verified delegated user access claims.
type VerifiedCaller struct {
	Peer   string
	Access identity.Access
}

// LogValue redacts VerifiedCaller to prevent logging user identity claims.
func (VerifiedCaller) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type callerKey struct{}

// Caller returns the [VerifiedCaller] attached to ctx by
// [Server.UnaryServerInterceptor].
func Caller(ctx context.Context) (VerifiedCaller, bool) {
	c, ok := ctx.Value(callerKey{}).(VerifiedCaller)
	return c, ok
}

type frozenPeer struct {
	profile     identity.DelegatedProfile
	methods     map[string][]string
	checkHealth bool
}

// Server enforces mutual TLS workload authorization and audience/delegator-bound
// user JWT verification for unary gRPC services.
type Server struct {
	trust   *identity.Trust
	peers   map[string]frozenPeer
	allowed *rpctls.PeerSet
}

// NewServer validates and freezes cfg, requiring non-empty Peers, unique
// delegator ClientIDs, valid method scopes, and at least one delegated method.
func NewServer(trust *identity.Trust, cfg ServerConfig) (*Server, error) {
	if len(cfg.Peers) == 0 {
		return nil, identity.ErrConfig.Field("Peers", configerr.Required)
	}
	allowed, err := rpctls.NewPeerSet(slices.Collect(maps.Keys(cfg.Peers)))
	if err != nil {
		return nil, identity.ErrConfig.Field("Peers", configerr.Invalid)
	}
	peers := make(map[string]frozenPeer, len(cfg.Peers))
	seenClients := make(map[string]bool)
	for peerDNS, policy := range cfg.Peers {
		frozen, err := cfg.freezePeer(policy)
		if err != nil {
			return nil, err
		}
		if id := frozen.profile.DelegatorClientID; id != "" {
			if seenClients[id] {
				return nil, identity.ErrConfig.Field("ClientID", configerr.Conflict)
			}
			seenClients[id] = true
		}
		peers[peerDNS] = frozen
	}
	if len(seenClients) == 0 {
		return nil, identity.ErrConfig.Field("Methods", configerr.Required)
	}
	if trust.Issuer() == "" {
		return nil, fmt.Errorf("delegation requires an initialized trust source: %w", configerr.ErrAssembly)
	}
	return &Server{trust: trust, peers: peers, allowed: allowed}, nil
}

func (cfg ServerConfig) freezePeer(policy PeerPolicy) (frozenPeer, error) {
	if len(policy.Methods) == 0 {
		if !policy.CheckHealth || policy.ClientID != "" {
			return frozenPeer{}, identity.ErrConfig.Field("Methods", configerr.Conflict)
		}
		return frozenPeer{checkHealth: true}, nil
	}

	methods := make(map[string][]string, len(policy.Methods))
	for _, method := range policy.Methods {
		if !peer.ValidFullMethod(method) || (policy.CheckHealth && method == health.Health_Check_FullMethodName) {
			return frozenPeer{}, identity.ErrConfig.Field("Methods", configerr.Invalid)
		}
		required, ok := normalizeScopes(cfg.Scopes[method])
		if !ok {
			return frozenPeer{}, identity.ErrConfig.Field("Scopes", configerr.Invalid)
		}
		methods[method] = required
	}
	profile := identity.DelegatedProfile{DelegatorClientID: policy.ClientID, Audience: cfg.Audience}
	if err := profile.Validate(); err != nil {
		return frozenPeer{}, err
	}
	return frozenPeer{profile: profile, methods: methods, checkHealth: policy.CheckHealth}, nil
}

// Ready reports whether the underlying identity trust source is ready to
// verify delegated tokens.
func (s *Server) Ready(ctx context.Context) error {
	if s == nil || len(s.peers) == 0 {
		return configerr.ErrAssembly
	}
	return s.trust.Ready(ctx)
}

// AllowedPeers returns a sorted slice of allowed mTLS peer DNS names.
func (s *Server) AllowedPeers() []string {
	if s == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(s.peers))
}

// NewTLSServer constructs a mutual TLS [*peer.Server] configured with
// [Server.UnaryServerInterceptor], startup verification for all granted unary
// methods, and a readiness check backed by [Server.Ready].
func (s *Server) NewTLSServer(cfg service.Server, files peer.TLS, register func(*grpc.Server), opts ...peer.ServerOption) (*peer.Server, error) {
	allowed := s.AllowedPeers()
	if len(allowed) == 0 {
		return nil, configerr.ErrAssembly
	}
	var methods []string
	for _, policy := range s.peers {
		for method := range policy.methods {
			methods = append(methods, method)
		}
	}
	policy := []peer.ServerOption{
		peer.WithUnaryInterceptors(s.UnaryServerInterceptor()),
		peer.WithRequiredUnaryMethods(methods...),
		peer.WithReadiness(func(ctx context.Context) bool { return s.Ready(ctx) == nil }),
	}
	return peer.NewTLSServer(cfg, files, allowed, register, append(policy, opts...)...)
}

// UnaryServerInterceptor returns an interceptor that verifies the mTLS peer
// identity, checks method authorization and strict incoming metadata
// (forbidding "authorization" on health probes), validates the delegated user
// bearer token against the peer's delegator ClientID and required scopes, marks
// uncommitted on deadline expiry or auth-source unavailability, and stores
// [VerifiedCaller] in the handler context.
func (s *Server) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		if s == nil || s.allowed == nil {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		peerDNS, ok := peer.Identity(ctx)
		if !ok {
			peerDNS, ok = s.allowed.MatchRPC(ctx)
		}
		if !ok {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		policy := s.peers[peerDNS]
		probe := policy.checkHealth && info.FullMethod == health.Health_Check_FullMethodName
		required := policy.methods[info.FullMethod]
		if !probe && len(required) == 0 {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		if !peer.AllowedMetadata(md, !probe) {
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		if probe {
			return handle(ctx, req)
		}
		raw, bearerStatus := identity.ParseBearer(md.Get("authorization"))
		if bearerStatus == identity.BearerMissing {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		if bearerStatus != identity.BearerValid {
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		access, err := s.trust.DelegatedAccess(ctx, raw, policy.profile)
		if err != nil {
			return nil, authenticationError(ctx, err, peerDNS, info.FullMethod)
		}
		if !access.HasAllScopes(required) {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		if err := ctx.Err(); err != nil {
			return nil, authenticationError(ctx, err, peerDNS, info.FullMethod)
		}
		verified := VerifiedCaller{Peer: peerDNS, Access: access}
		return handle(context.WithValue(ctx, callerKey{}, verified), req)
	}
}

func authenticationError(ctx context.Context, err error, peerDNS, method string) error {
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	case errors.Is(err, context.DeadlineExceeded):
		peer.MarkUncommitted(ctx)
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	case errors.Is(err, identity.ErrUnavailable):
		reason := identity.AuthSourceFailure(err)
		recordAuthSourceError(ctx, reason, peerDNS, method)
		peer.MarkUncommitted(ctx)
		if reason == identity.AuthSourceTimeout {
			return status.Error(codes.DeadlineExceeded, "deadline exceeded")
		}
		return status.Error(codes.Unavailable, "unavailable")
	default:
		return status.Error(codes.Unauthenticated, "unauthorized")
	}
}

func recordAuthSourceError(ctx context.Context, reason identity.AuthSourceReason, peerDNS, method string) {
	identity.RecordAuthSourceError(ctx, reason)
	slog.LogAttrs(ctx, slog.LevelWarn, "delegated authentication",
		slog.String("outcome", string(reason)), slog.String("peer", peerDNS), slog.String("method", method))
	trace.SpanFromContext(ctx).AddEvent("delegated authentication", trace.WithAttributes(
		attribute.String("outcome", string(reason)), attribute.String("peer", peerDNS), attribute.String("method", method)))
}
