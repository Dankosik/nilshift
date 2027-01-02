// Package bearer provides fail-closed HTTP bearer authentication middleware,
// route-scope protection, and actor policy constructors backed by identity.Trust.
package bearer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

// Handler builds a complete bearer-authenticated API http.Handler combining
// BearerForRoutes, Protect(routes...), and web.APIHandler.
func Handler(trust *identity.Trust, profile identity.Profile, routes ...web.Routes) (http.Handler, error) {
	authenticate, err := BearerForRoutes(trust, profile)
	if err != nil {
		return nil, err
	}
	mux, err := Protect(routes...)
	if err != nil {
		return nil, err
	}
	return web.APIHandler(authenticate(mux))
}

// Protect registers routes onto a protected *http.ServeMux that checks each
// route's declared scopes against identity.Caller before invoking its handler.
func Protect(routes ...web.Routes) (*http.ServeMux, error) {
	return ProtectWithReservedPaths(nil, routes...)
}

// ProtectWithReservedPaths behaves like Protect while reserving every
// non-empty path in reserved from route registration. Every declared non-empty
// scope is validated with identity.ValidScope before registration.
func ProtectWithReservedPaths(reserved []string, routes ...web.Routes) (*http.ServeMux, error) {
	for _, group := range routes {
		for _, policy := range group.Policies {
			for _, scope := range policy.Scopes {
				if scope != "" && !identity.ValidScope(scope) {
					return nil, identity.ErrConfig.Field("Scope", configerr.Invalid)
				}
			}
		}
	}
	return web.ProtectWithReservedPaths(func(ctx context.Context, scopes []string) error {
		_, err := scopedCaller(ctx, scopes)
		return err
	}, reserved, routes...)
}

func scopedCaller(ctx context.Context, required []string) (identity.Access, error) {
	caller, ok := identity.Caller(ctx)
	if !ok {
		return identity.Access{}, web.StatusError(http.StatusInternalServerError)
	}
	if !caller.HasAllScopes(required) {
		return identity.Access{}, web.StatusError(http.StatusForbidden)
	}
	return caller, nil
}

// AccessPolicy constructs a *web.ActorPolicy that requires scopes on
// identity.Caller and yields the verified identity.Access directly as the actor.
//
// Callers must reuse the exact same returned *web.ActorPolicy pointer between
// route registration (Route) and handler execution (RequireActor); creating a
// separate policy causes RequireActor to fail closed with HTTP 500.
func AccessPolicy(problem func(context.Context, http.ResponseWriter, error), scopes ...string) *web.ActorPolicy[identity.Access] {
	return ActorPolicy(scopes, func(_ context.Context, caller identity.Access) (identity.Access, error) {
		return caller, nil
	}, problem)
}

// ActorPolicy constructs a *web.ActorPolicy that checks scopes on
// identity.Caller and then resolves a product actor A via authorize. Returns
// nil if authorize is nil.
//
// Callers must share the exact same returned *web.ActorPolicy pointer between
// route registration (Route) and handler execution (RequireActor); copying the
// struct or constructing a second policy causes RequireActor to fail closed
// with HTTP 500 so one policy's grant cannot satisfy another.
func ActorPolicy[A any](scopes []string, authorize func(context.Context, identity.Access) (A, error), problem func(context.Context, http.ResponseWriter, error)) *web.ActorPolicy[A] {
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

// Bearer returns middleware that verifies an RFC 9068 bearer token against
// trust and profile, requires scope, sets Cache-Control: no-store, and attaches
// identity.SubjectToken to the request context. Rejects ambiguous requests
// carrying both Authorization and __Host-session cookies with 401.
func Bearer(trust *identity.Trust, profile identity.Profile, scope string) (func(http.Handler) http.Handler, error) {
	if !identity.ValidScope(scope) {
		return nil, identity.ErrConfig.Field("Scope", configerr.Invalid)
	}
	return bearer(trust, profile, scope)
}

// BearerForRoutes returns middleware that verifies an RFC 9068 bearer token
// against trust and profile, sets Cache-Control: no-store, and attaches
// identity.SubjectToken to the request context, leaving per-route scope checks
// to Protect or ProtectWithReservedPaths.
func BearerForRoutes(trust *identity.Trust, profile identity.Profile) (func(http.Handler) http.Handler, error) {
	return bearer(trust, profile, "")
}

func bearer(trust *identity.Trust, profile identity.Profile, scope string) (func(http.Handler) http.Handler, error) {
	if trust.Issuer() == "" {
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
			ctx = auth.subject.Context(ctx)
			web.ServeWithContext(ctx, next, w, r)
		})
	}, nil
}

// RequestBearer extracts a bearer token from r's Authorization header via
// identity.ParseBearer, returning identity.BearerAmbiguous if r also carries
// an identity.SessionCookie so mixed credential requests fail closed.
func RequestBearer(r *http.Request) (string, identity.BearerStatus) {
	if r == nil {
		return "", identity.BearerMissing
	}
	token, status := identity.ParseBearer(r.Header.Values("Authorization"))
	if status != identity.BearerMissing && len(r.CookiesNamed(identity.SessionCookie)) != 0 {
		return "", identity.BearerAmbiguous
	}
	return token, status
}

type bearerAuth struct {
	invalidToken bool
	subject      identity.SubjectToken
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
		identity.RecordAuthSourceError(r.Context(), identity.AuthSourceReason(auth.outcome))
		web.DependencyUnavailable(w)
		return
	}
	web.Problem(w, auth.status)
}

func authenticateBearer(r *http.Request, trust *identity.Trust, profile identity.Profile, scope string) (auth bearerAuth, respond bool) {
	token, bearerStatus := RequestBearer(r)
	switch {
	case bearerStatus == identity.BearerMissing:
		return bearerAuth{outcome: "missing", status: http.StatusUnauthorized}, true
	case bearerStatus == identity.BearerAmbiguous:
		return bearerAuth{outcome: "ambiguous", status: http.StatusUnauthorized}, true
	case bearerStatus != identity.BearerValid:
		return bearerAuth{outcome: "invalid", status: http.StatusUnauthorized}, true
	}
	subject, err := trust.VerifySubject(r.Context(), token, profile)
	sourceFailure := identity.AuthSourceFailure(err)
	switch {
	case r.Context().Err() == context.Canceled && errors.Is(err, context.Canceled):
		return bearerAuth{}, false
	case errors.Is(err, context.DeadlineExceeded):
		return bearerAuth{outcome: "request_timeout", status: http.StatusGatewayTimeout}, true
	case sourceFailure != "":
		return bearerAuth{outcome: string(sourceFailure), status: http.StatusServiceUnavailable}, true
	case errors.Is(err, identity.ErrExpired):
		return bearerAuth{outcome: "expired", status: http.StatusUnauthorized, invalidToken: true}, true
	case err != nil:
		return bearerAuth{outcome: "invalid", status: http.StatusUnauthorized, invalidToken: true}, true
	case scope != "" && !subject.Access().HasScope(scope):
		return bearerAuth{outcome: "insufficient_scope", status: http.StatusForbidden}, true
	}
	return bearerAuth{
		subject: subject,
		outcome: "accepted",
		status:  http.StatusOK,
	}, true
}
