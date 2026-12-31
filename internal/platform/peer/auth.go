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

	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/service/configerr"
)

func ValidFullMethod(method string) bool {
	rest, ok := strings.CutPrefix(method, "/")
	svc, op, _ := strings.Cut(rest, "/")
	return ok && protoreflect.FullName(svc).IsValid() && protoreflect.Name(op).IsValid()
}

type identityKey struct{}

func Identity(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(identityKey{}).(string)
	return id, ok && id != ""
}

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

type ServiceAccess map[string][]string

func (a ServiceAccess) UnaryServerInterceptor() (grpc.UnaryServerInterceptor, error) {
	grants, err := a.freeze()
	if err != nil {
		return nil, err
	}
	peers, err := rpctls.NewPeerSet(slices.Collect(maps.Keys(grants)))
	if err != nil {
		return nil, err
	}
	authenticate := authenticatePeer(peers)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		return authenticate(ctx, req, info, func(ctx context.Context, req any) (any, error) {
			return grants.authorize(ctx, req, info, handle)
		})
	}, nil
}

func (a ServiceAccess) freeze() (ServiceAccess, error) {
	grants := make(ServiceAccess, len(a))
	for _, name := range slices.Sorted(maps.Keys(a)) {
		frozen := slices.Clone(a[name])
		slices.Sort(frozen)
		for i, method := range frozen {
			if !ValidFullMethod(method) || strings.HasPrefix(method, "/"+health.Health_ServiceDesc.ServiceName+"/") {
				return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Invalid)
			}
			if i > 0 && method == frozen[i-1] {
				return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Conflict)
			}
		}
		grants[name] = frozen
	}
	return grants, nil
}

func (a ServiceAccess) allows(name, method string) bool {
	methods, known := a[name]
	return known && (method == health.Health_Check_FullMethodName || slices.Contains(methods, method))
}

func (a ServiceAccess) authorize(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
	name, ok := Identity(ctx)
	if !ok || !a.allows(name, info.FullMethod) {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if !AllowedMetadata(md, false) {
		return nil, status.Error(codes.Unauthenticated, "unauthorized")
	}
	return handle(ctx, req)
}

func authenticatePeer(allowedPeers *rpctls.PeerSet) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		id, ok := allowedPeers.MatchRPC(ctx)
		if !ok {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		return handle(context.WithValue(ctx, identityKey{}, id), req)
	}
}
