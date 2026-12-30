package identity

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/otelmetric"
	"example.com/backend/internal/platform/web"
)

const (
	SessionCookie   = "__Host-session"
	bearerScopeName = "example.com/backend/internal/platform/identity/bearer"
)

type subjectKey struct{}

type SubjectToken struct {
	Access Access
	raw    string
}

func (SubjectToken) String() string { return "[redacted]" }

func (SubjectToken) GoString() string { return "identity.SubjectToken{[redacted]}" }

func (SubjectToken) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (SubjectToken) MarshalText() ([]byte, error) {
	return nil, errors.New("subject token cannot be marshaled")
}

func (t SubjectToken) Raw() string { return t.raw }

func Caller(ctx context.Context) (Access, bool) {
	subj, ok := SubjectTokenFromContext(ctx)
	return subj.Access, ok
}

func SubjectTokenFromContext(ctx context.Context) (SubjectToken, bool) {
	subj, ok := ctx.Value(subjectKey{}).(SubjectToken)
	return subj, ok && subj.raw != ""
}

type AuthSourceReason string

const (
	AuthSourceUnavailable AuthSourceReason = "source_unavailable"
	AuthSourceTimeout     AuthSourceReason = "source_timeout"
)

var sourceErrors = otelmetric.Bind(bearerScopeName, func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("auth_source_errors_total")
})

func AuthSourceFailure(err error) AuthSourceReason {
	switch {
	case errors.Is(err, errSourceTimeout):
		return AuthSourceTimeout
	case errors.Is(err, ErrUnavailable):
		return AuthSourceUnavailable
	default:
		return ""
	}
}

func RecordAuthSourceError(ctx context.Context, reason AuthSourceReason) {
	if reason != AuthSourceUnavailable && reason != AuthSourceTimeout {
		return
	}
	counter, err := sourceErrors()
	if err != nil {
		return
	}
	counter.Add(ctx, 1, metric.WithAttributes(attribute.String("access.reason", string(reason))))
}

func Protect(routes ...web.Routes) (*http.ServeMux, error) {
	for _, group := range routes {
		for _, policy := range group.Policies {
			for _, scope := range policy.Scopes {
				if scope != "" && !ValidScope(scope) {
					return nil, ErrConfig.Field("Scope", configerr.Invalid)
				}
			}
		}
	}
	return web.Protect(func(ctx context.Context, scopes []string) error {
		_, err := scopedCaller(ctx, scopes)
		return err
	}, routes...)
}

func scopedCaller(ctx context.Context, required []string) (Access, error) {
	caller, ok := Caller(ctx)
	if !ok {
		return Access{}, web.StatusError(http.StatusInternalServerError)
	}
	if !caller.HasAllScopes(required) {
		return Access{}, web.StatusError(http.StatusForbidden)
	}
	return caller, nil
}

func AccessPolicy(problem func(context.Context, http.ResponseWriter, error), scopes ...string) *web.ActorPolicy[Access] {
	return ActorPolicy(scopes, func(_ context.Context, caller Access) (Access, error) {
		return caller, nil
	}, problem)
}

func ActorPolicy[A any](scopes []string, authorize func(context.Context, Access) (A, error), problem func(context.Context, http.ResponseWriter, error)) *web.ActorPolicy[A] {
	if authorize == nil {
		return nil
	}
	required := slices.Clone(scopes)
	return &web.ActorPolicy[A]{
		Scopes: slices.Clone(required),
		Authorize: func(ctx context.Context) (A, error) {
			var zero A
			caller, err := scopedCaller(ctx, required)
			if err != nil {
				return zero, err
			}
			return authorize(ctx, caller)
		},
		Problem: problem,
	}
}

func Bearer(trust *Trust, profile Profile, scope string) (func(http.Handler) http.Handler, error) {
	if !ValidScope(scope) {
		return nil, ErrConfig.Field("Scope", configerr.Invalid)
	}
	return bearer(trust, profile, scope)
}

func BearerForRoutes(trust *Trust, profile Profile) (func(http.Handler) http.Handler, error) {
	return bearer(trust, profile, "")
}

func bearer(trust *Trust, profile Profile, scope string) (func(http.Handler) http.Handler, error) {
	if !trust.initialized() {
		return nil, fmt.Errorf("bearer requires a trust source: %w", configerr.ErrAssembly)
	}
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth, respond := authenticateBearer(r, trust, profile, scope)
			if !respond {
				return
			}
			ctx := r.Context()
			slog.LogAttrs(ctx, slog.LevelInfo, "bearer authentication", slog.String("outcome", auth.outcome))
			trace.SpanFromContext(ctx).AddEvent("bearer authentication", trace.WithAttributes(attribute.String("outcome", auth.outcome)))
			w.Header().Set("Cache-Control", "no-store")
			if auth.status != http.StatusOK {
				auth.reject(w, r)
				return
			}
			ctx = context.WithValue(ctx, subjectKey{}, auth.subject)
			web.ServeWithContext(ctx, next, w, r)
		})
	}, nil
}

type BearerStatus uint8

const (
	BearerMissing BearerStatus = iota
	BearerAmbiguous
	BearerInvalid
	BearerValid
)

func ParseBearer(values []string) (string, BearerStatus) {
	if len(values) == 0 {
		return "", BearerMissing
	}
	if len(values) != 1 || strings.Contains(values[0], ",") {
		return "", BearerAmbiguous
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	token = strings.TrimLeft(token, " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t") {
		return "", BearerInvalid
	}
	return token, BearerValid
}

func RequestBearer(r *http.Request) (string, BearerStatus) {
	if r == nil {
		return "", BearerMissing
	}
	token, status := ParseBearer(r.Header.Values("Authorization"))
	if status != BearerMissing && len(r.CookiesNamed(SessionCookie)) != 0 {
		return "", BearerAmbiguous
	}
	return token, status
}

type bearerAuth struct {
	invalidToken bool
	subject      SubjectToken
	outcome      string
	status       int
}

func (auth bearerAuth) reject(w http.ResponseWriter, r *http.Request) {
	web.CloseUnread(w, r)
	switch auth.status {
	case http.StatusUnauthorized:
		challenge := "Bearer"
		if auth.invalidToken {
			challenge = `Bearer error="invalid_token"`
		}
		w.Header().Set("WWW-Authenticate", challenge)
	case http.StatusServiceUnavailable:
		RecordAuthSourceError(r.Context(), AuthSourceReason(auth.outcome))
		web.DependencyUnavailable(w)
		return
	}
	web.Problem(w, auth.status)
}

func authenticateBearer(r *http.Request, trust *Trust, profile Profile, scope string) (auth bearerAuth, respond bool) {
	token, bearerStatus := RequestBearer(r)
	switch {
	case bearerStatus == BearerMissing:
		return bearerAuth{outcome: "missing", status: http.StatusUnauthorized}, true
	case bearerStatus == BearerAmbiguous:
		return bearerAuth{outcome: "ambiguous", status: http.StatusUnauthorized}, true
	case bearerStatus != BearerValid:
		return bearerAuth{outcome: "invalid", status: http.StatusUnauthorized}, true
	}
	caller, err := trust.Access(r.Context(), token, profile)
	sourceFailure := AuthSourceFailure(err)
	switch {
	case r.Context().Err() == context.Canceled && errors.Is(err, context.Canceled):
		return bearerAuth{}, false
	case errors.Is(err, context.DeadlineExceeded):
		return bearerAuth{outcome: "request_timeout", status: http.StatusGatewayTimeout}, true
	case sourceFailure != "":
		return bearerAuth{outcome: string(sourceFailure), status: http.StatusServiceUnavailable}, true
	case errors.Is(err, ErrExpired):
		return bearerAuth{outcome: "expired", status: http.StatusUnauthorized, invalidToken: true}, true
	case err != nil:
		return bearerAuth{outcome: "invalid", status: http.StatusUnauthorized, invalidToken: true}, true
	case scope != "" && !caller.HasScope(scope):
		return bearerAuth{outcome: "insufficient_scope", status: http.StatusForbidden}, true
	}
	return bearerAuth{
		subject: SubjectToken{Access: caller, raw: token},
		outcome: "accepted",
		status:  http.StatusOK,
	}, true
}
