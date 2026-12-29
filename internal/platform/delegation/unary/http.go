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
	switch {
	case errors.Is(f, identity.ErrConfig):
		web.Problem(w, http.StatusInternalServerError)
	case f.Stage == exchange:
		writeExchangeProblem(ctx, w, f)
	case f.Stage == invalidReply && f.Kind == readOperation:
		web.Problem(w, http.StatusBadGateway)
	case f.Stage == invalidReply:
		web.OutcomeUnknown(w)
	default:
		rejections.writeRPCProblem(w, f)
	}
}

func (rejections Rejections) writeRPCProblem(w http.ResponseWriter, f *CallError) {
	code := status.Code(f.cause)
	switch {
	case f.Stage == rpc && code == codes.AlreadyExists && rejections.AlreadyExists != nil:
		rejections.AlreadyExists(w)
	case f.Stage == rpc && code == codes.FailedPrecondition && rejections.FailedPrecondition != nil:
		rejections.FailedPrecondition(w)
	case code == codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case code == codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case code == codes.Unauthenticated && f.subjectExpired:
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case code == codes.Unauthenticated:
		web.DependencyUnavailable(w)
	case f.Kind == readOperation && code == codes.NotFound:
		web.Problem(w, http.StatusNotFound)
	case f.Kind == readOperation || f.Stage == beforeDispatch || f.OwnerConfirmedUncommitted:
		writeTransportProblem(w, f, code)
	default:
		web.OutcomeUnknown(w)
	}
}

func writeTransportProblem(w http.ResponseWriter, f *CallError, code codes.Code) {
	switch code {
	case codes.DeadlineExceeded:
		web.Problem(w, http.StatusGatewayTimeout)
	case codes.ResourceExhausted:
		switch {
		case f.OwnerConfirmedUncommitted:
			web.DependencyUnavailable(w)
		case f.Stage == beforeDispatch && f.Kind == writeOperation:
			web.Problem(w, http.StatusRequestEntityTooLarge)
		default:
			web.Problem(w, http.StatusBadGateway)
		}
	case codes.Unavailable:
		web.DependencyUnavailable(w)
	case codes.Internal, codes.Canceled:
		web.Problem(w, http.StatusInternalServerError)
	default:
		if f.Kind == readOperation {
			web.Problem(w, http.StatusInternalServerError)
		} else {
			web.OutcomeUnknown(w)
		}
	}
}
