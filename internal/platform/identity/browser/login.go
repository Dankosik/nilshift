package browser

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"strings"
	"uuid"

	"golang.org/x/oauth2"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/web"
)

var errTokenTimeout = errors.New("browser token exchange timeout")

type loginCallback struct {
	attempt *authState
	code    string
	issuer  string
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	previous, err := sessionCookie(r)
	state, stateErr := stateCookie(r)
	if err != nil || stateErr != nil || hasQuery(r.URL) {
		reject(w, r, actionLogin, http.StatusBadRequest)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	ep, err := s.trust.Endpoints(r.Context())
	if err != nil {
		rejectUnavailable(w, r, actionLogin, err)
		return
	}
	pending := s.unsealState(state, loginFlow)
	if err := s.clearSessions(r.Context(), pending, ""); err != nil {
		rejectErr(w, r, actionLogin, err)
		return
	}
	attempt := authState{
		Flow:                      loginFlow,
		State:                     rand.Text(),
		Verifier:                  oauth2.GenerateVerifier(),
		Nonce:                     rand.Text(),
		Session:                   rand.Text(),
		PreviousSessionCookieHash: cookieHash(previous),
	}
	if err := s.writeAuthCookie(w, attempt); err != nil {
		reject(w, r, actionLogin, http.StatusServiceUnavailable)
		return
	}
	oauthCfg := s.oauthConfig(ep)
	location := oauthCfg.AuthCodeURL(attempt.State,
		oauth2.S256ChallengeOption(attempt.Verifier),
		oauth2.SetAuthURLParam("nonce", attempt.Nonce),
	)
	w.Header().Set("Location", location)
	w.WriteHeader(http.StatusFound)
	record(r.Context(), actionLogin, outcomeStarted)
}

func (s *Server) callback(w http.ResponseWriter, r *http.Request) {
	if !web.NoBody(w, r) {
		return
	}
	ctx := r.Context()
	cb, ok := s.parseLoginCallback(r)
	if !ok {
		reject(w, r, actionCallback, http.StatusBadRequest)
		return
	}
	ep, err := s.trust.Endpoints(ctx)
	if err != nil {
		rejectUnavailable(w, r, actionExchange, err)
		return
	}
	if ep.AuthResponseISS && cb.issuer != s.trust.Issuer() {
		reject(w, r, actionCallback, http.StatusBadRequest)
		return
	}
	token, ok := s.exchangeCode(w, r, ep, cb.code, cb.attempt.Verifier)
	if !ok {
		return
	}
	principal, ok := s.verifyCallbackTokens(w, r, token, cb.attempt.Nonce)
	if !ok {
		return
	}
	account, err := s.prepareAccount(ctx, Identity{Issuer: principal.Issuer, Subject: principal.Subject})
	if err != nil {
		rejectErr(w, r, actionAccount, err)
		return
	}
	if err := s.createSession(ctx, cb.attempt, account, principal); err != nil {
		rejectErr(w, r, actionCallback, err)
		return
	}
	authCookieKind.clear(w)
	sessionCookieKind.set(w, cb.attempt.Session, 0)
	redirectSeeOther(w, "/")
	record(ctx, actionCallback, outcomeAccepted)
}

func (s *Server) parseLoginCallback(r *http.Request) (loginCallback, bool) {
	if _, err := sessionCookie(r); err != nil {
		return loginCallback{}, false
	}
	query, attempt, ok := s.verifyProviderReturn(r, loginFlow)
	if !ok {
		return loginCallback{}, false
	}
	code := singleValue(query["code"])
	if code == "" {
		return loginCallback{}, false
	}
	issuer := singleValue(query["iss"])
	if query.Has("iss") && issuer != s.trust.Issuer() {
		return loginCallback{}, false
	}
	return loginCallback{attempt: attempt, code: code, issuer: issuer}, true
}

func (s *Server) prepareAccount(ctx context.Context, user Identity) (uuid.UUID, error) {
	if s.accounts.OnLogin != nil {
		if err := s.accounts.OnLogin(ctx, s.pool, user); err != nil {
			return uuid.Nil(), accountError(ctx, err)
		}
	}
	return s.resolveAccount(ctx, user)
}

func (s *Server) exchangeCode(w http.ResponseWriter, r *http.Request, ep identity.Endpoints, code, verifier string) (*oauth2.Token, bool) {
	ctx, cancel := context.WithTimeoutCause(r.Context(), s.settings.TokenTimeout, errTokenTimeout)
	defer cancel()
	ctx = context.WithValue(ctx, oauth2.HTTPClient, s.client)
	cfg := s.oauthConfig(ep)
	token, err := cfg.Exchange(ctx, code, oauth2.VerifierOption(verifier))
	if err == nil {
		return token, true
	}
	switch {
	case isInvalidGrant(err):
		reject(w, r, actionExchange, http.StatusBadRequest)
	case errors.Is(context.Cause(ctx), errTokenTimeout):
		rejectOutcome(w, r, actionExchange, outcomeTimeout, http.StatusServiceUnavailable)
	default:
		rejectUnavailable(w, r, actionExchange, err)
	}
	return nil, false
}

func isInvalidGrant(err error) bool {
	e, ok := errors.AsType[*oauth2.RetrieveError](err)
	return ok && e.ErrorCode == "invalid_grant"
}

func (s *Server) verifyCallbackTokens(w http.ResponseWriter, r *http.Request, token *oauth2.Token, nonce string) (identity.Principal, bool) {
	ctx := r.Context()
	idToken, _ := token.Extra("id_token").(string)
	if idToken == "" {
		reject(w, r, actionExchange, http.StatusBadGateway)
		return identity.Principal{}, false
	}
	if !strings.EqualFold(token.TokenType, "Bearer") {
		reject(w, r, actionExchange, http.StatusBadRequest)
		return identity.Principal{}, false
	}
	principal, err := s.trust.VerifyLoginID(ctx, idToken, identity.IDBinding{
		ClientID:    s.settings.ClientID,
		Nonce:       nonce,
		AccessToken: token.AccessToken,
	})
	if err != nil {
		identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
		rejectErr(w, r, actionIDToken, err)
		return identity.Principal{}, false
	}
	if s.settings.Scope == "" {
		return principal, true
	}
	access, err := s.trust.Access(ctx, token.AccessToken, s.settings.Profile)
	if err != nil {
		identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
		rejectErr(w, r, actionAccessToken, err)
		return identity.Principal{}, false
	}
	if principal.Issuer != access.Issuer || principal.Subject != access.Subject || (access.SID != "" && access.SID != principal.SID) {
		reject(w, r, actionCallback, http.StatusBadRequest)
		return identity.Principal{}, false
	}
	if !access.HasScope(s.settings.Scope) {
		reject(w, r, actionScope, http.StatusForbidden)
		return identity.Principal{}, false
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
