package unary

import (
	"context"
	"errors"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func writeExchangeProblem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled) && r.Context().Err() != nil:
		return
	case errors.Is(err, delegation.ErrMissingSubject):
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, identity.ErrExpired), errors.Is(err, identity.ErrInvalid):
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, delegation.ErrScopeDenied), errors.Is(err, delegation.ErrExchangeDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, delegation.ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.DependencyUnavailable(w)
	}
}

func WriteProblem(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	f, ok := errors.AsType[*CallError](err)
	if !ok || errors.Is(err, identity.ErrConfig) {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	if f.Stage == exchange {
		writeExchangeProblem(w, r, f)
		return
	}
	code := status.Code(f.cause)
	switch {
	case code == codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
		return
	case code == codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
		return
	case code == codes.Unauthenticated && f.Expired:
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
		return
	case code == codes.Unauthenticated:
		web.DependencyUnavailable(w)
		return
	case f.Kind == readOperation && code == codes.NotFound:
		web.Problem(w, http.StatusNotFound)
		return
	}
	if f.Kind == readOperation || f.Stage == beforeDispatch || f.OwnerConfirmedUncommitted {
		switch {
		case code == codes.DeadlineExceeded:
			web.Problem(w, http.StatusGatewayTimeout)
			return
		case code == codes.ResourceExhausted && !f.OwnerConfirmedUncommitted:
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
	if f.Kind == readOperation {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	web.OutcomeUnknown(w)
}
