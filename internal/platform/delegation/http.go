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

func (e *Exchanger) WriteRPCWriteProblem(w http.ResponseWriter, r *http.Request, err error, creds Credentials, trailer metadata.MD) {
	switch code := status.Code(err); code {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case codes.FailedPrecondition:
		web.IdempotencyPayloadMismatch(w)
	case codes.Unauthenticated:
		e.writeUnauthenticated(w, creds)
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded, codes.Canceled, codes.Internal:
		if code == codes.Canceled && r.Context().Err() != nil {
			return
		}
		if !peer.Uncommitted(trailer) {
			web.OutcomeUnknown(w)
			return
		}
		switch code {
		case codes.Unavailable, codes.ResourceExhausted:
			web.DependencyUnavailable(w)
		case codes.DeadlineExceeded:
			web.Problem(w, http.StatusGatewayTimeout)
		default:
			web.Problem(w, http.StatusInternalServerError)
		}
	default:
		web.OutcomeUnknown(w)
	}
}

func (e *Exchanger) WriteRPCReadProblem(w http.ResponseWriter, r *http.Request, err error, creds Credentials, trailer metadata.MD) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case codes.NotFound:
		web.Problem(w, http.StatusNotFound)
	case codes.Unauthenticated:
		e.writeUnauthenticated(w, creds)
	case codes.Unavailable:
		web.DependencyUnavailable(w)
	case codes.ResourceExhausted:
		if peer.Uncommitted(trailer) {
			web.DependencyUnavailable(w)
			return
		}
		web.Problem(w, http.StatusBadGateway)
	case codes.DeadlineExceeded:
		web.Problem(w, http.StatusGatewayTimeout)
	case codes.Canceled:
		if r.Context().Err() != nil {
			return
		}
		web.Problem(w, http.StatusInternalServerError)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}

func (e *Exchanger) writeUnauthenticated(w http.ResponseWriter, creds Credentials) {
	if !creds.Access.ExpiresAt.After(e.trust.Now()) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
		return
	}
	web.DependencyUnavailable(w)
}
