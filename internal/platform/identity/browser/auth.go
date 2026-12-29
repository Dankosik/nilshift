package browser

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"uuid"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"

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

var errTokenTimeout = errors.New("browser token exchange timeout")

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
				if r.Pattern == "" && req.Pattern != "" {
					r.Pattern = req.Pattern
				}
				if req.MultipartForm != nil {
					r.MultipartForm = req.MultipartForm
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

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	previous, err := sessionCookie(r)
	if err != nil || r.URL.RawQuery != "" || len(r.CookiesNamed(authCookie)) > 1 {
		reject(w, r, "login", http.StatusBadRequest)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	ep, err := s.trust.Endpoints(r.Context())
	if err != nil {
		rejectUnavailable(w, r, "login", err)
		return
	}
	if st, ok := s.readState(r); ok && st.Flow == loginFlow {
		if err := s.cancelLogin(r.Context(), st, ""); err != nil {
			rejectErr(w, r, "login", err)
			return
		}
	}
	state, verifier, nonce := rand.Text(), oauth2.GenerateVerifier(), rand.Text()
	var prev []byte
	if previous != "" {
		prev = cookieHash(previous)
	}
	if err := s.sealState(w, authState{
		Flow: loginFlow, State: state, Verifier: verifier, Nonce: nonce,
		Session: rand.Text(), PreviousSessionCookieHash: prev,
	}); err != nil {
		reject(w, r, "login", http.StatusServiceUnavailable)
		return
	}
	oauthCfg := s.oauthConfig(ep)
	w.Header().Set("Location", oauthCfg.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oauth2.SetAuthURLParam("nonce", nonce)))
	w.WriteHeader(http.StatusFound)
	record(r.Context(), "login", "started")
}

func (s *Server) callback(w http.ResponseWriter, r *http.Request) {
	if !web.NoBody(w, r) {
		return
	}
	ctx := r.Context()
	q, err := url.ParseQuery(r.URL.RawQuery)
	_, cookieErr := sessionCookie(r)
	authorizationCode, issuer := one(q["code"]), one(q["iss"])
	if err != nil || cookieErr != nil || authorizationCode == "" || q.Has("error") ||
		(q.Has("iss") && issuer != s.trust.Issuer()) {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	st, ok := s.openState(r, one(q["state"]), loginFlow)
	if !ok {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	ep, err := s.trust.Endpoints(ctx)
	if err != nil {
		rejectUnavailable(w, r, "exchange", err)
		return
	}
	if ep.AuthResponseISS && issuer != s.trust.Issuer() {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	exchangeCtx, cancel := context.WithTimeoutCause(ctx, s.settings.TokenTimeout, errTokenTimeout)
	defer cancel()
	oauthCfg := s.oauthConfig(ep)
	token, err := oauthCfg.Exchange(context.WithValue(exchangeCtx, oauth2.HTTPClient, s.client), authorizationCode, oauth2.VerifierOption(st.Verifier))
	if err != nil {
		if e, ok := errors.AsType[*oauth2.RetrieveError](err); ok && e.ErrorCode == "invalid_grant" {
			reject(w, r, "exchange", http.StatusBadRequest)
			return
		}
		if errors.Is(context.Cause(exchangeCtx), errTokenTimeout) {
			record(ctx, "exchange", "timeout")
			web.DependencyUnavailable(w)
			return
		}
		rejectUnavailable(w, r, "exchange", err)
		return
	}
	principal, ok := s.verifyCallbackTokens(w, r, token, st.Nonce)
	if !ok {
		return
	}
	user := Identity{Issuer: principal.Issuer, Subject: principal.Subject}
	if s.accounts.OnLogin != nil {
		if err := s.accounts.OnLogin(ctx, user); err != nil {
			rejectErr(w, r, "account", accountError(ctx, err))
			return
		}
	}
	account, err := s.resolveAccount(ctx, user)
	if err != nil {
		rejectErr(w, r, "account", err)
		return
	}
	cookie, err := s.createSession(ctx, st, account, principal)
	if err != nil {
		rejectErr(w, r, "callback", err)
		return
	}
	clearCookie(w, authCookie)
	setSessionCookie(w, cookie)
	w.Header().Set("Location", "/")
	w.WriteHeader(http.StatusSeeOther)
	record(ctx, "callback", "accepted")
}

func (s *Server) verifyCallbackTokens(w http.ResponseWriter, r *http.Request, token *oauth2.Token, nonce string) (identity.Principal, bool) {
	ctx := r.Context()
	idToken, _ := token.Extra("id_token").(string)
	if idToken == "" {
		reject(w, r, "exchange", http.StatusBadGateway)
		return identity.Principal{}, false
	}
	if !strings.EqualFold(token.TokenType, "Bearer") {
		reject(w, r, "exchange", http.StatusBadRequest)
		return identity.Principal{}, false
	}
	principal, err := s.trust.VerifyLoginID(ctx, idToken, identity.IDBinding{
		ClientID: s.settings.ClientID, Nonce: nonce, AccessToken: token.AccessToken,
	})
	if err != nil {
		identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
		rejectErr(w, r, "id_token", err)
		return identity.Principal{}, false
	}
	if s.settings.Scope != "" {
		access, err := s.trust.Access(ctx, token.AccessToken, s.settings.Profile)
		if err != nil {
			identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
			rejectErr(w, r, "access_token", err)
			return identity.Principal{}, false
		}
		if principal.Issuer != access.Issuer || principal.Subject != access.Subject || (access.SID != "" && access.SID != principal.SID) {
			reject(w, r, "callback", http.StatusBadRequest)
			return identity.Principal{}, false
		}
		if !access.HasScope(s.settings.Scope) {
			reject(w, r, "scope", http.StatusForbidden)
			return identity.Principal{}, false
		}
	}
	return principal, true
}

func (s *Server) oauthConfig(ep identity.Endpoints) oauth2.Config {
	scopes := []string{"openid"}
	if s.settings.Scope != "" {
		scopes = append(scopes, s.settings.Scope)
	}
	return oauth2.Config{
		ClientID:     s.settings.ClientID,
		ClientSecret: s.clientSecret,
		RedirectURL:  s.settings.Origin + callbackPath,
		Scopes:       scopes,
		Endpoint: oauth2.Endpoint{
			AuthURL:   ep.AuthURL,
			TokenURL:  ep.TokenURL,
			AuthStyle: oauth2.AuthStyleInHeader,
		},
	}
}

func (s *Server) endSession(w http.ResponseWriter, r *http.Request) bool {
	if !s.checkCSRF(w, r, "logout") {
		return false
	}
	cookie, err := sessionCookie(r)
	if err != nil {
		reject(w, r, "logout", http.StatusUnauthorized)
		return false
	}
	web.CloseUnread(w, r)
	if st, ok := s.readState(r); ok && st.Flow == loginFlow {
		err = s.cancelLogin(r.Context(), st, cookie)
	} else {
		err = s.deleteSession(r.Context(), cookie)
	}
	if err != nil {
		rejectErr(w, r, "logout", err)
		return false
	}
	clearCookie(w, identity.SessionCookie)
	record(r.Context(), "logout", "accepted")
	return true
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if !s.endSession(w, r) {
		return
	}
	clearCookie(w, authCookie)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) logoutSSO(w http.ResponseWriter, r *http.Request) {
	if !s.endSession(w, r) {
		return
	}
	ep, err := s.trust.Endpoints(r.Context())
	if err != nil {
		clearCookie(w, authCookie)
		rejectUnavailable(w, r, "sso", err)
		return
	}
	if ep.EndSessionURL == "" {
		clearCookie(w, authCookie)
		w.Header().Set("Location", "/")
		w.WriteHeader(http.StatusSeeOther)
		return
	}
	state := rand.Text()
	if err := s.sealState(w, authState{State: state, Flow: logoutFlow}); err != nil {
		clearCookie(w, authCookie)
		reject(w, r, "sso", http.StatusServiceUnavailable)
		return
	}
	params := url.Values{
		"client_id":                {s.settings.ClientID},
		"post_logout_redirect_uri": {s.settings.Origin + signedOutPath},
		"state":                    {state},
	}
	w.Header().Set("Location", ep.EndSessionURL+"?"+params.Encode())
	w.WriteHeader(http.StatusSeeOther)
}

func (s *Server) signedOut(w http.ResponseWriter, r *http.Request) {
	if !web.NoBody(w, r) {
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || query.Has("error") {
		reject(w, r, "sso", http.StatusBadRequest)
		return
	}
	if _, ok := s.openState(r, one(query["state"]), logoutFlow); !ok {
		reject(w, r, "sso", http.StatusBadRequest)
		return
	}
	clearCookie(w, authCookie)
	record(r.Context(), "sso", "returned")
	w.Header().Set("Location", "/")
	w.WriteHeader(http.StatusSeeOther)
}

func (s *Server) backchannel(w http.ResponseWriter, r *http.Request) {
	media, _, err := mime.ParseMediaType(one(r.Header.Values("Content-Type")))
	if err != nil || media != "application/x-www-form-urlencoded" || r.URL.RawQuery != "" ||
		r.ContentLength > BackchannelMaxBytes || len(r.Header.Values("Content-Encoding")) != 0 {
		reject(w, r, "backchannel", http.StatusBadRequest)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, BackchannelMaxBytes)
	err = r.ParseForm()
	if errors.Is(err, os.ErrDeadlineExceeded) {
		reject(w, r, "backchannel", http.StatusRequestTimeout)
		return
	}
	logoutToken := one(r.PostForm["logout_token"])
	if err != nil || len(r.PostForm) != 1 || logoutToken == "" {
		reject(w, r, "backchannel", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	principal, err := s.trust.VerifyLogout(ctx, logoutToken, s.settings.ClientID)
	if err != nil {
		identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
	} else {
		err = s.revokeSID(ctx, principal)
	}
	if err != nil {
		rejectErr(w, r, "backchannel", err)
		return
	}
	record(ctx, "backchannel", "accepted")
	w.WriteHeader(http.StatusOK)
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
