package delegation

import (
	"context"
	"errors"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/web"
)

func WriteExchangeProblem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled) && r.Context().Err() != nil:
		return
	case errors.Is(err, ErrMissingSubject):
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, identity.ErrExpired), errors.Is(err, identity.ErrInvalid):
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, ErrScopeDenied), errors.Is(err, ErrExchangeDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.DependencyUnavailable(w)
	}
}

type RPCOutcome struct {
	Read         bool
	BeforeInvoke bool
	Expired      bool
	Uncommitted  bool
}

func (e *Exchanger) WriteRPCWriteProblem(w http.ResponseWriter, r *http.Request, err error, creds Credentials, trailer metadata.MD) {
	WriteRPCProblem(w, r, err, RPCOutcome{BeforeInvoke: rpcclient.NotInvoked(err), Expired: e.Expired(creds), Uncommitted: peer.Uncommitted(trailer)})
}

func (e *Exchanger) WriteRPCReadProblem(w http.ResponseWriter, r *http.Request, err error, creds Credentials, trailer metadata.MD) {
	WriteRPCProblem(w, r, err, RPCOutcome{Read: true, Expired: e.Expired(creds), Uncommitted: peer.Uncommitted(trailer)})
}

func WriteRPCProblem(w http.ResponseWriter, r *http.Request, err error, outcome RPCOutcome) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	code := status.Code(err)
	switch {
	case code == codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case code == codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case code == codes.Unauthenticated && outcome.Expired:
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case code == codes.Unauthenticated:
		web.DependencyUnavailable(w)
	case outcome.Read && code == codes.NotFound:
		web.Problem(w, http.StatusNotFound)
	case !outcome.Read && code == codes.FailedPrecondition:
		web.IdempotencyPayloadMismatch(w)
	case !outcome.Read && !outcome.BeforeInvoke && !outcome.Uncommitted:
		web.OutcomeUnknown(w)
	case code == codes.DeadlineExceeded:
		web.Problem(w, http.StatusGatewayTimeout)
	case code == codes.ResourceExhausted && !outcome.Uncommitted:
		web.Problem(w, http.StatusBadGateway)
	case code == codes.Unavailable || code == codes.ResourceExhausted:
		web.DependencyUnavailable(w)
	case !outcome.Read && code != codes.Internal && code != codes.Canceled:
		web.OutcomeUnknown(w)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
