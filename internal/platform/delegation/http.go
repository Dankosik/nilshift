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

type RPCOperation string

const (
	ReadOperation  RPCOperation = "read"
	WriteOperation RPCOperation = "write"
)

type RPCEvidence struct {
	BeforeDispatch            bool
	OwnerConfirmedUncommitted bool
	Expired                   bool
}

func (e *Exchanger) WriteRPCWriteProblem(w http.ResponseWriter, r *http.Request, err error, creds Credentials, trailer metadata.MD) {
	WriteRPCProblem(w, r, err, WriteOperation, RPCEvidence{
		BeforeDispatch:            rpcclient.StoppedBeforeDispatch(err),
		Expired:                   e.Expired(creds.Access),
		OwnerConfirmedUncommitted: peer.Uncommitted(trailer),
	})
}

func (e *Exchanger) WriteRPCReadProblem(w http.ResponseWriter, r *http.Request, err error, creds Credentials, trailer metadata.MD) {
	WriteRPCProblem(w, r, err, ReadOperation, RPCEvidence{
		Expired:                   e.Expired(creds.Access),
		OwnerConfirmedUncommitted: peer.Uncommitted(trailer),
	})
}

func WriteRPCProblem(w http.ResponseWriter, r *http.Request, err error, op RPCOperation, facts RPCEvidence) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	code := status.Code(err)
	switch {
	case code == codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
		return
	case code == codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
		return
	case code == codes.Unauthenticated && facts.Expired:
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
		return
	case code == codes.Unauthenticated:
		web.DependencyUnavailable(w)
		return
	case op == ReadOperation && code == codes.NotFound:
		web.Problem(w, http.StatusNotFound)
		return
	case op != ReadOperation && code == codes.FailedPrecondition:
		web.IdempotencyPayloadMismatch(w)
		return
	}
	if op == ReadOperation || facts.BeforeDispatch || facts.OwnerConfirmedUncommitted {
		switch {
		case code == codes.DeadlineExceeded:
			web.Problem(w, http.StatusGatewayTimeout)
			return
		case code == codes.ResourceExhausted && !facts.OwnerConfirmedUncommitted:
			web.Problem(w, http.StatusBadGateway)
			return
		case code == codes.Unavailable || code == codes.ResourceExhausted:
			web.DependencyUnavailable(w)
			return
		case code == codes.Internal || code == codes.Canceled:
			web.Problem(w, http.StatusInternalServerError)
			return
		}
	}
	if op == ReadOperation {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	web.OutcomeUnknown(w)
}
