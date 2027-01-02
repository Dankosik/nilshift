package peer

import (
	"context"
	"maps"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"

	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/service/configerr"
)

// ValidFullMethod reports whether method is a canonical gRPC full method name
// of the form "/package.Service/Method" with valid Protobuf identifiers.
func ValidFullMethod(method string) bool {
	rest, ok := strings.CutPrefix(method, "/")
	svc, op, _ := strings.Cut(rest, "/")
	return ok && protoreflect.FullName(svc).IsValid() && protoreflect.Name(op).IsValid()
}

type identityKey struct{}

// Identity returns the verified mTLS peer DNS name attached to ctx by a TLS
// peer server or [ServiceAccess.UnaryServerInterceptor].
func Identity(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(identityKey{}).(string)
	return id, ok && id != ""
}

// AllowedMetadata reports whether md contains only permitted transport and
// trace propagation headers, plus "authorization" when allowAuthorization is true.
func AllowedMetadata(md metadata.MD, allowAuthorization bool) bool {
	for key := range md {
		switch key {
		case ":authority", "content-type", "user-agent", "grpc-accept-encoding", "traceparent", "tracestate":
		case "authorization":
			if !allowAuthorization {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// ServiceAccess maps exact peer DNS names to their allowed unary gRPC full
// method names. Every listed peer is implicitly permitted to call
// grpc.health.v1.Health/Check; listing health methods explicitly is rejected.
type ServiceAccess map[string][]string

// UnaryServerInterceptor clones and validates a, returning an interceptor that
// authenticates the mTLS peer certificate, authorizes the target unary method,
// and rejects unexpected incoming metadata (including "authorization").
func (a ServiceAccess) UnaryServerInterceptor() (grpc.UnaryServerInterceptor, error) {
	policy, err := a.freeze()
	if err != nil {
		return nil, err
	}
	peers, err := rpctls.NewPeerSet(policy.peerNames())
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		authed, err := authenticateContext(ctx, peers)
		if err != nil {
			return nil, err
		}
		return policy.authorize(authed, req, info, handle)
	}, nil
}

type accessPolicy struct {
	peers   []string
	methods map[string][]string
}

func (a ServiceAccess) freeze() (accessPolicy, error) {
	names := slices.Sorted(maps.Keys(a))
	grants := make(map[string][]string, len(a))
	for _, name := range names {
		frozen, err := freezeMethods(a[name])
		if err != nil {
			return accessPolicy{}, err
		}
		grants[name] = frozen
	}
	return accessPolicy{peers: names, methods: grants}, nil
}

func freezeMethods(methods []string) ([]string, error) {
	frozen := slices.Clone(methods)
	slices.Sort(frozen)
	healthPrefix := "/" + health.Health_ServiceDesc.ServiceName + "/"
	for i, method := range frozen {
		if !ValidFullMethod(method) || strings.HasPrefix(method, healthPrefix) {
			return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Invalid)
		}
		if i > 0 && method == frozen[i-1] {
			return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Conflict)
		}
	}
	return frozen, nil
}

func (p accessPolicy) peerNames() []string {
	return p.peers
}

func (p accessPolicy) allows(name, method string) bool {
	methods, known := p.methods[name]
	return known && (method == health.Health_Check_FullMethodName || slices.Contains(methods, method))
}

func (p accessPolicy) authorize(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
	name, ok := Identity(ctx)
	if !ok || !p.allows(name, info.FullMethod) {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if !AllowedMetadata(md, false) {
		return nil, status.Error(codes.Unauthenticated, "unauthorized")
	}
	return handle(ctx, req)
}

func (p accessPolicy) requiredMethods() []string {
	var all []string
	for _, name := range p.peers {
		all = append(all, p.methods[name]...)
	}
	slices.Sort(all)
	return slices.Compact(all)
}

func authenticateContext(ctx context.Context, allowedPeers *rpctls.PeerSet) (context.Context, error) {
	id, ok := allowedPeers.MatchRPC(ctx)
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	return context.WithValue(ctx, identityKey{}, id), nil
}

func authenticatePeer(allowedPeers *rpctls.PeerSet) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		authed, err := authenticateContext(ctx, allowedPeers)
		if err != nil {
			return nil, err
		}
		return handle(authed, req)
	}
}
