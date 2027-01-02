package browser

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"uuid"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
)

const (
	// BackchannelMaxBytes caps the form-encoded POST body accepted on /auth/backchannel-logout (64 KiB).
	BackchannelMaxBytes = 64 << 10
	callbackPath        = "/auth/callback"
	signedOutPath       = "/auth/signed-out"
)

type authAction string

const (
	actionServer      authAction = "server"
	actionRoute       authAction = "route"
	actionSession     authAction = "session"
	actionCSRF        authAction = "csrf"
	actionAccount     authAction = "account"
	actionLogin       authAction = "login"
	actionCallback    authAction = "callback"
	actionExchange    authAction = "exchange"
	actionIDToken     authAction = "id_token"
	actionAccessToken authAction = "access_token"
	actionScope       authAction = "scope"
	actionLogout      authAction = "logout"
	actionSSO         authAction = "sso"
	actionBackchannel authAction = "backchannel"
)

type authOutcome string

const (
	outcomeAccepted     authOutcome = "accepted"
	outcomeStarted      authOutcome = "started"
	outcomeReturned     authOutcome = "returned"
	outcomeDenied       authOutcome = "denied"
	outcomeUnavailable  authOutcome = "unavailable"
	outcomeTimeout      authOutcome = "timeout"
	outcomeInvalidReply authOutcome = "invalid_reply"
	outcomeUnknown      authOutcome = "outcome_unknown"
)

type authRoute struct {
	method         string
	path           string
	providerReturn bool
	handle         func(*Server, http.ResponseWriter, *http.Request)
}

var authRoutes = []authRoute{
	{method: http.MethodGet, path: "/auth/login", handle: (*Server).login},
	{method: http.MethodGet, path: callbackPath, providerReturn: true, handle: (*Server).callback},
	{method: http.MethodGet, path: "/auth/session", handle: (*Server).sessionView},
	{method: http.MethodPost, path: "/auth/logout", handle: (*Server).logout},
	{method: http.MethodPost, path: "/auth/logout/sso", handle: (*Server).logoutSSO},
	{method: http.MethodGet, path: signedOutPath, providerReturn: true, handle: (*Server).signedOut},
	{method: http.MethodPost, path: "/auth/backchannel-logout", handle: (*Server).backchannel},
}

type accountKey struct{}

// AccountID extracts the authenticated nonzero account UUID stored in ctx by Server.Handler.
func AccountID(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(accountKey{}).(uuid.UUID)
	return id, ok && id != uuid.Nil()
}

// Handler wraps protected with BFF session authentication and mounts the auth
// endpoints (/auth/login, /auth/callback, /auth/session, /auth/logout,
// /auth/logout/sso, /auth/signed-out, /auth/backchannel-logout). Every response
// sets Cache-Control: no-store and Referrer-Policy: no-referrer. Protected
// requests validate the __Host-session cookie, enforce Origin/Sec-Fetch-Site
// CSRF checks on non-safe methods, extend idle_until up to absolute_until,
// recheck Accounts.Lookup, and attach the account UUID for AccountID.
func (s *Server) Handler(protected http.Handler) http.Handler {
	if web.MissingHandler(protected) {
		protected = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if !s.initialized() {
			reject(w, r, actionServer, http.StatusServiceUnavailable)
			return
		}
		if s.serveAuthRoute(w, r) {
			return
		}
		account, ok := s.authorize(w, r, extendIdleDeadline)
		if !ok {
			return
		}
		ctx := context.WithValue(r.Context(), accountKey{}, account)
		web.ServeWithContext(ctx, protected, w, r)
	})
}

func (s *Server) serveAuthRoute(w http.ResponseWriter, r *http.Request) bool {
	clean := path.Clean(r.URL.Path)
	for _, route := range authRoutes {
		if r.Method != route.method || clean != route.path {
			continue
		}
		if r.URL.EscapedPath() != route.path || (route.providerReturn && !s.atOrigin(r)) {
			reject(w, r, actionRoute, http.StatusBadRequest)
			return true
		}
		r.Pattern = route.method + " " + route.path
		route.handle(s, w, r)
		return true
	}
	return false
}

func (s *Server) atOrigin(r *http.Request) bool {
	return "https://"+r.Host == s.settings.Origin && (r.URL.Scheme == "" || r.URL.Scheme == "https")
}

func (s *Server) verifyProviderReturn(r *http.Request, flow authFlow) (url.Values, *authState, bool) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || query.Has("error") {
		return nil, nil, false
	}
	state := singleValue(query["state"])
	value, err := stateCookie(r)
	if err != nil || state == "" {
		return nil, nil, false
	}
	attempt := s.unsealState(value, flow)
	if attempt == nil || subtle.ConstantTimeCompare([]byte(state), []byte(attempt.State)) != 1 {
		return nil, nil, false
	}
	return query, attempt, true
}

func (s *Server) sessionView(w http.ResponseWriter, r *http.Request) {
	id, ok := s.authorize(w, r, leaveIdleDeadline)
	if !ok || !web.NoBody(w, r) {
		return
	}
	web.JSON(w, http.StatusOK, struct {
		ID uuid.UUID `json:"accountId"`
	}{ID: id})
}

func (s *Server) authorize(w http.ResponseWriter, r *http.Request, mode idleDeadlineMode) (uuid.UUID, bool) {
	cookie, err := sessionCookie(r)
	if err != nil || cookie == "" {
		reject(w, r, actionSession, http.StatusUnauthorized)
		return uuid.Nil(), false
	}
	if !s.checkCSRF(w, r, actionCSRF) {
		return uuid.Nil(), false
	}
	row, err := s.loadSession(r.Context(), cookie, mode)
	if errors.Is(err, identity.ErrInvalid) {
		reject(w, r, actionSession, http.StatusUnauthorized)
		return uuid.Nil(), false
	}
	if err != nil {
		rejectUnavailable(w, r, actionSession, err)
		return uuid.Nil(), false
	}
	current, err := s.resolveAccount(r.Context(), Identity{Issuer: s.trust.Issuer(), Subject: row.subject})
	if err != nil {
		rejectErr(w, r, actionAccount, err)
		return uuid.Nil(), false
	}
	if current != row.account {
		reject(w, r, actionAccount, http.StatusForbidden)
		return uuid.Nil(), false
	}
	record(r.Context(), actionSession, outcomeAccepted)
	return current, true
}

func (s *Server) checkCSRF(w http.ResponseWriter, r *http.Request, action authAction) bool {
	if isSafeMethod(r.Method) || s.isSameOrigin(r) {
		return true
	}
	reject(w, r, action, http.StatusForbidden)
	return false
}

func isSafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}

func (s *Server) isSameOrigin(r *http.Request) bool {
	origins := r.Header.Values("Origin")
	sites := r.Header.Values("Sec-Fetch-Site")
	if len(origins) == 0 && len(sites) == 0 {
		return false
	}
	if len(origins) != 0 && singleValue(origins) != s.settings.Origin {
		return false
	}
	if len(sites) != 0 {
		site := singleValue(sites)
		if site != "same-origin" && site != "none" {
			return false
		}
	}
	return true
}

func (s *Server) resolveAccount(ctx context.Context, user Identity) (uuid.UUID, error) {
	id, err := s.accounts.Lookup(ctx, s.pool, user)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && id == uuid.Nil()) {
		return uuid.Nil(), ErrForbidden
	}
	if err != nil {
		return uuid.Nil(), accountError(ctx, err)
	}
	return id, nil
}

func accountError(ctx context.Context, err error) error {
	if errors.Is(err, ErrForbidden) {
		return ErrForbidden
	}
	return writeErr(ctx, err)
}

func singleValue(values []string) string {
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

func hasQuery(u *url.URL) bool {
	return u.RawQuery != "" || u.ForceQuery
}

func redirectSeeOther(w http.ResponseWriter, location string) {
	w.Header().Set("Location", location)
	w.WriteHeader(http.StatusSeeOther)
}

func rejectErr(w http.ResponseWriter, r *http.Request, action authAction, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		ctx := r.Context()
		record(context.WithoutCancel(ctx), action, outcomeUnknown)
		trace.SpanFromContext(ctx).SetStatus(codes.Error, string(outcomeUnknown))
		web.CloseUnread(w, r)
		if ctx.Err() == context.Canceled {
			web.RequestCanceled(w)
		} else {
			web.DependencyUnavailable(w)
		}
	case errors.Is(err, ErrForbidden):
		reject(w, r, action, http.StatusForbidden)
	case errors.Is(err, identity.ErrInvalid):
		reject(w, r, action, http.StatusBadRequest)
	default:
		rejectUnavailable(w, r, action, err)
	}
}

func rejectUnavailable(w http.ResponseWriter, r *http.Request, action authAction, err error) {
	if r.Context().Err() == context.Canceled && errors.Is(err, context.Canceled) {
		web.CloseUnread(w, r)
		web.RequestCanceled(w)
		return
	}
	reject(w, r, action, http.StatusServiceUnavailable)
}

func record(ctx context.Context, action authAction, outcome authOutcome) {
	slog.LogAttrs(ctx, slog.LevelInfo, "browser authentication",
		slog.String("action", string(action)),
		slog.String("outcome", string(outcome)),
	)
	trace.SpanFromContext(ctx).AddEvent("browser authentication", trace.WithAttributes(
		attribute.String("action", string(action)),
		attribute.String("outcome", string(outcome)),
	))
}

func reject(w http.ResponseWriter, r *http.Request, action authAction, code int) {
	rejectOutcome(w, r, action, outcomeForStatus(code), code)
}

func outcomeForStatus(code int) authOutcome {
	switch code {
	case http.StatusServiceUnavailable:
		return outcomeUnavailable
	case http.StatusRequestTimeout:
		return outcomeTimeout
	case http.StatusBadGateway:
		return outcomeInvalidReply
	default:
		return outcomeDenied
	}
}

func rejectOutcome(w http.ResponseWriter, r *http.Request, action authAction, outcome authOutcome, code int) {
	web.CloseUnread(w, r)
	record(r.Context(), action, outcome)
	if code == http.StatusServiceUnavailable {
		web.DependencyUnavailable(w)
		return
	}
	web.Problem(w, code)
}
