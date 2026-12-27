package peer

import (
	"context"
	"regexp"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/peer/internal/rpcstatus"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/service/configerr"
)

var methodSegmentPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

func ValidFullMethod(method string) bool {
	rest, ok := strings.CutPrefix(method, "/")
	if !ok {
		return false
	}
	svc, op, ok := strings.Cut(rest, "/")
	if !ok || svc == "" || op == "" || strings.Contains(op, "/") {
		return false
	}
	for seg := range strings.SplitSeq(svc, ".") {
		if !methodSegmentPattern.MatchString(seg) {
			return false
		}
	}
	return methodSegmentPattern.MatchString(op)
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

func ServiceOnlyInterceptor(allowedPeers, allowedMethods []string) (grpc.UnaryServerInterceptor, error) {
	peers, err := rpctls.NewPeerSet(allowedPeers)
	if err != nil {
		return nil, err
	}
	return serviceOnlyInterceptor(peers, allowedMethods)
}

func serviceOnlyInterceptor(peers *rpctls.PeerSet, allowedMethods []string) (grpc.UnaryServerInterceptor, error) {
	if len(allowedMethods) == 0 {
		return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Required)
	}
	methods := make(map[string]struct{}, len(allowedMethods))
	for _, method := range allowedMethods {
		if !ValidFullMethod(method) {
			return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Invalid)
		}
		if _, dup := methods[method]; dup {
			return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Conflict)
		}
		methods[method] = struct{}{}
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		peerDNS, ok := Identity(ctx)
		if !ok || !peers.Contains(peerDNS) {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		if _, ok := methods[info.FullMethod]; !ok {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		if !AllowedMetadata(md, false) {
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		return handle(ctx, req)
	}, nil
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
