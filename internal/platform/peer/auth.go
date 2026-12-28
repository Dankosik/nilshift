package peer

import (
	"context"
	"maps"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"

	"example.com/backend/internal/platform/peer/internal/rpcstatus"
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

func (a ServiceAccess) checkRegistration(g *grpc.Server) error {
	services := g.GetServiceInfo()
	for _, methods := range a {
		for _, method := range methods {
			service, name, _ := strings.Cut(method[1:], "/")
			if !slices.ContainsFunc(services[service].Methods, func(m grpc.MethodInfo) bool {
				return m.Name == name && !m.IsClientStream && !m.IsServerStream
			}) {
				return rpctls.ErrConfig.Field("AllowedMethods", configerr.Conflict)
			}
		}
	}
	return nil
}

func (a ServiceAccess) interceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		name, ok := Identity(ctx)
		methods, allowed := a[name]
		if !ok || !allowed || (info.FullMethod != health.Health_Check_FullMethodName && !slices.Contains(methods, info.FullMethod)) {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		if !AllowedMetadata(md, false) {
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		return handle(ctx, req)
	}
}

func authenticatePeer(ctx context.Context, allowedPeers *rpctls.PeerSet) (context.Context, error) {
	if allowedPeers == nil {
		return ctx, nil
	}
	id, ok := peerIdentity(ctx, allowedPeers)
	if !ok {
		return ctx, rpcstatus.Public(status.Error(codes.PermissionDenied, "forbidden"))
	}
	return context.WithValue(ctx, identityKey{}, id), nil
}

func peerIdentity(ctx context.Context, allowedPeers *rpctls.PeerSet) (string, bool) {
	p, ok := grpcpeer.FromContext(ctx)
	if !ok {
		return "", false
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return "", false
	}
	return allowedPeers.Match(tlsInfo.State)
}
