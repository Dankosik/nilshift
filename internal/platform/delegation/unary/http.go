package unary

import (
	"context"
	"errors"
	"net/http"

	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func writeExchangeProblem(ctx context.Context, w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.Canceled) && ctx.Err() != nil:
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

func (rejections Rejections) problem(ctx context.Context, w http.ResponseWriter, err error) {
	f, ok := errors.AsType[*CallError](err)
	if ctx.Err() == context.Canceled && (errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled) {
		if ok && f.Stage == rpc && f.Kind == writeOperation && !f.OwnerConfirmedUncommitted {
			trace.SpanFromContext(ctx).SetStatus(otelcodes.Error, "outcome_unknown")
		}
		return
	}
	if !ok {
		web.Error(w, err)
		return
	}
	if errors.Is(f, identity.ErrConfig) {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	if f.Stage == exchange {
		writeExchangeProblem(ctx, w, f)
		return
	}
	if f.Stage == invalidReply {
		if f.Kind == readOperation {
			web.Problem(w, http.StatusBadGateway)
		} else {
			web.OutcomeUnknown(w)
		}
		return
	}
	code := status.Code(f.cause)
	switch {
	case f.Stage == rpc && code == codes.AlreadyExists && rejections.AlreadyExists != nil:
		rejections.AlreadyExists(w)
		return
	case f.Stage == rpc && code == codes.FailedPrecondition && rejections.FailedPrecondition != nil:
		rejections.FailedPrecondition(w)
		return
	case code == codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
		return
	case code == codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
		return
	case code == codes.Unauthenticated && f.subjectExpired:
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
		case code == codes.ResourceExhausted && f.Stage == beforeDispatch && f.Kind == writeOperation && !f.OwnerConfirmedUncommitted:
			web.Problem(w, http.StatusRequestEntityTooLarge)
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
