package browser

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"path"
	"uuid"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
)

const (
	BackchannelMaxBytes = 64 << 10
	loginPath           = "/auth/login"
	callbackPath        = "/auth/callback"
	sessionPath         = "/auth/session"
	logoutPath          = "/auth/logout"
	logoutSSOPath       = "/auth/logout/sso"
	signedOutPath       = "/auth/signed-out"
	backchannelPath     = "/auth/backchannel-logout"
)

type authRoute struct {
	method, path  string
	requireOrigin bool
	handle        func(*Server, http.ResponseWriter, *http.Request)
}

var authRoutes = []authRoute{
	{method: http.MethodGet, path: loginPath, handle: (*Server).login},
	{method: http.MethodGet, path: callbackPath, requireOrigin: true, handle: (*Server).callback},
	{method: http.MethodGet, path: sessionPath, handle: (*Server).sessionView},
	{method: http.MethodPost, path: logoutPath, handle: (*Server).logout},
	{method: http.MethodPost, path: logoutSSOPath, handle: (*Server).logoutSSO},
	{method: http.MethodGet, path: signedOutPath, requireOrigin: true, handle: (*Server).signedOut},
	{method: http.MethodPost, path: backchannelPath, handle: (*Server).backchannel},
}

type accountKey struct{}

func AccountID(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(accountKey{}).(uuid.UUID)
	return id, ok && id != uuid.Nil()
}

func (s *Server) Handler(protected http.Handler) http.Handler {
	if protected == nil {
		protected = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if s == nil || s.pool == nil {
			reject(w, r, "server", http.StatusServiceUnavailable)
			return
		}
		if spec, matched, valid := matchAuthRoute(r, s.settings.Origin); matched {
			if !valid {
				reject(w, r, "route", http.StatusBadRequest)
				return
			}
			r.Pattern = spec.method + " " + spec.path
			spec.handle(s, w, r)
			return
		}
		if account, ok := s.authorize(w, r, extendIdleDeadline); ok {
			req := r.WithContext(context.WithValue(r.Context(), accountKey{}, account))
			defer func() {
				r.MultipartForm = req.MultipartForm
				if r.Pattern == "" && req.Pattern != "" {
					r.Pattern = req.Pattern
				}
			}()
			protected.ServeHTTP(w, req)
		}
	})
}

func matchAuthRoute(r *http.Request, origin string) (spec authRoute, matched, valid bool) {
	clean := path.Clean(r.URL.Path)
	for _, spec := range authRoutes {
		if r.Method == spec.method && clean == spec.path {
			ok := r.URL.EscapedPath() == spec.path &&
				(!spec.requireOrigin || ("https://"+r.Host == origin && (r.URL.Scheme == "" || r.URL.Scheme == "https")))
			return spec, true, ok
		}
	}
	return authRoute{}, false, false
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
		reject(w, r, "session", http.StatusUnauthorized)
		return uuid.Nil(), false
	}
	if !s.checkCSRF(w, r, "csrf") {
		return uuid.Nil(), false
	}
	row, err := s.loadSession(r.Context(), cookie, mode)
	if errors.Is(err, identity.ErrInvalid) {
		reject(w, r, "session", http.StatusUnauthorized)
		return uuid.Nil(), false
	}
	if err != nil {
		rejectUnavailable(w, r, "session", err)
		return uuid.Nil(), false
	}
	current, err := s.resolveAccount(r.Context(), Identity{Issuer: s.trust.Issuer(), Subject: row.subject})
	if err != nil {
		rejectErr(w, r, "account", err)
		return uuid.Nil(), false
	}
	if current != row.account {
		reject(w, r, "account", http.StatusForbidden)
		return uuid.Nil(), false
	}
	record(r.Context(), "session", "accepted")
	return current, true
}

func (s *Server) checkCSRF(w http.ResponseWriter, r *http.Request, action string) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	sfs, orig := r.Header.Values("Sec-Fetch-Site"), r.Header.Values("Origin")
	if len(sfs) > 1 || len(orig) > 1 || (len(sfs) == 0 && len(orig) == 0) ||
		(len(orig) == 1 && orig[0] != s.settings.Origin) ||
		(len(sfs) == 1 && sfs[0] != "same-origin" && sfs[0] != "none") {
		reject(w, r, action, http.StatusForbidden)
		return false
	}
	return true
}

func (s *Server) resolveAccount(ctx context.Context, user Identity) (uuid.UUID, error) {
	id, err := s.accounts.Lookup(ctx, user)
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

func one(values []string) string {
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

func rejectErr(w http.ResponseWriter, r *http.Request, action string, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		ctx := r.Context()
		record(context.WithoutCancel(ctx), action, "outcome_unknown")
		trace.SpanFromContext(ctx).SetStatus(codes.Error, "outcome_unknown")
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

func rejectUnavailable(w http.ResponseWriter, r *http.Request, action string, err error) {
	if r.Context().Err() == context.Canceled && errors.Is(err, context.Canceled) {
		web.CloseUnread(w, r)
		web.RequestCanceled(w)
		return
	}
	reject(w, r, action, http.StatusServiceUnavailable)
}

func record(ctx context.Context, action, outcome string) {
	slog.LogAttrs(ctx, slog.LevelInfo, "browser authentication", slog.String("action", action), slog.String("outcome", outcome))
	trace.SpanFromContext(ctx).AddEvent("browser authentication", trace.WithAttributes(
		attribute.String("action", action), attribute.String("outcome", outcome)))
}

func reject(w http.ResponseWriter, r *http.Request, action string, code int) {
	web.CloseUnread(w, r)
	switch code {
	case http.StatusServiceUnavailable:
		record(r.Context(), action, "unavailable")
		web.DependencyUnavailable(w)
	case http.StatusRequestTimeout:
		record(r.Context(), action, "timeout")
		web.Problem(w, code)
	case http.StatusBadGateway:
		record(r.Context(), action, "invalid_reply")
		web.Problem(w, code)
	default:
		record(r.Context(), action, "denied")
		web.Problem(w, code)
	}
}
