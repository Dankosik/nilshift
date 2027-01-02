package web

import (
	"context"
	"errors"
	"net/http"
	"slices"
)

// ActorPolicy authenticates and authorizes requests for an HTTP operation and
// binds the verified actor A to the request context under the policy's pointer
// identity.
//
// Callers must reuse the exact same *ActorPolicy pointer between route
// registration (Route) and handler execution (RequireActor); copying the
// struct or constructing a second policy causes RequireActor to fail closed
// with 500 Internal Server Error so a grant from one policy cannot satisfy
// another.
type ActorPolicy[A any] struct {
	// Scopes lists the required scopes checked against the route declaration.
	Scopes []string
	// Authenticate optionally wraps the authorization step with credential
	// verification middleware.
	Authenticate func(http.Handler) http.Handler
	// Authorize resolves and authorizes the actor from the request context;
	// required for Route to return a valid RoutePolicy.
	Authorize func(context.Context) (A, error)
	// Problem writes the HTTP error response when Authorize returns an error;
	// required for Route to return a valid RoutePolicy.
	Problem func(context.Context, http.ResponseWriter, error)
}

type grantKey struct{}

type grant[A any] struct {
	policy *ActorPolicy[A]
	actor  A
}

// ServeWithContext invokes next with r.WithContext(ctx) and propagates
// MultipartForm and Pattern back onto r before returning (including on panic)
// so outer instrumentation and multipart cleanup observe them.
func ServeWithContext(ctx context.Context, next http.Handler, w http.ResponseWriter, r *http.Request) {
	req := r.WithContext(ctx)
	defer func() {
		r.MultipartForm = req.MultipartForm
		if r.Pattern == "" {
			r.Pattern = req.Pattern
		}
	}()
	next.ServeHTTP(w, req)
}

// Route returns a RoutePolicy backed by p. Returns the zero RoutePolicy
// (rejected by Protect) if p, p.Authorize, or p.Problem is nil.
func (p *ActorPolicy[A]) Route() RoutePolicy {
	if p == nil || p.Authorize == nil || p.Problem == nil {
		return RoutePolicy{}
	}
	return RoutePolicy{Scopes: slices.Clone(p.Scopes), Protect: p.protect}
}

func (p *ActorPolicy[A]) protect(next http.Handler) http.Handler {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		actor, err := p.Authorize(ctx)
		if err != nil {
			if w, handled := tryErrorHandle(w, err, func(w http.ResponseWriter, err error) {
				p.Problem(ctx, w, err)
			}); !handled {
				resetHeaders(w)
				if errors.Is(ctx.Err(), context.Canceled) {
					RequestCanceled(w)
				} else {
					Error(w, err)
				}
			}
			return
		}
		granted := context.WithValue(ctx, grantKey{}, grant[A]{policy: p, actor: actor})
		ServeWithContext(granted, next, w, r)
	})
	if p.Authenticate != nil {
		return p.Authenticate(h)
	}
	return h
}

// RequireActor extracts the actor granted by p from r.Context().
// If no grant is present or the grant was issued by a different *ActorPolicy
// instance, RequireActor fails closed by writing a 500 Internal Server Error
// problem response and returning the zero value and false.
func (p *ActorPolicy[A]) RequireActor(w http.ResponseWriter, r *http.Request) (A, bool) {
	g, ok := r.Context().Value(grantKey{}).(grant[A])
	if !ok || g.policy != p {
		Problem(w, http.StatusInternalServerError)
		var zero A
		return zero, false
	}
	return g.actor, true
}
