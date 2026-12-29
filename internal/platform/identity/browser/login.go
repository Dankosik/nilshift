package browser

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"golang.org/x/oauth2"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

var errTokenTimeout = errors.New("browser token exchange timeout")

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
	pending := s.readState(r, loginFlow)
	if err := s.clearSessions(r.Context(), pending, ""); err != nil {
		rejectErr(w, r, "login", err)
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
	if err := s.sealState(w, attempt); err != nil {
		reject(w, r, "login", http.StatusServiceUnavailable)
		return
	}
	oauthCfg := s.oauthConfig(ep)
	location := oauthCfg.AuthCodeURL(attempt.State,
		oauth2.S256ChallengeOption(attempt.Verifier),
		oauth2.SetAuthURLParam("nonce", attempt.Nonce),
	)
	w.Header().Set("Location", location)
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
	attempt := s.openState(r, one(q["state"]), loginFlow)
	if attempt == nil {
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
	token := s.exchangeCode(w, r, ep, authorizationCode, attempt.Verifier)
	if token == nil {
		return
	}
	principal, ok := s.verifyCallbackTokens(w, r, token, attempt.Nonce)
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
	if err := s.createSession(ctx, attempt, account, principal); err != nil {
		rejectErr(w, r, "callback", err)
		return
	}
	clearCookie(w, authCookie)
	setSessionCookie(w, attempt.Session)
	w.Header().Set("Location", "/")
	w.WriteHeader(http.StatusSeeOther)
	record(ctx, "callback", "accepted")
}

func (s *Server) exchangeCode(w http.ResponseWriter, r *http.Request, ep identity.Endpoints, code, verifier string) *oauth2.Token {
	ctx, cancel := context.WithTimeoutCause(r.Context(), s.settings.TokenTimeout, errTokenTimeout)
	defer cancel()
	ctx = context.WithValue(ctx, oauth2.HTTPClient, s.client)
	cfg := s.oauthConfig(ep)
	token, err := cfg.Exchange(ctx, code, oauth2.VerifierOption(verifier))
	if err == nil {
		return token
	}
	if e, ok := errors.AsType[*oauth2.RetrieveError](err); ok && e.ErrorCode == "invalid_grant" {
		reject(w, r, "exchange", http.StatusBadRequest)
	} else if errors.Is(context.Cause(ctx), errTokenTimeout) {
		record(r.Context(), "exchange", "timeout")
		web.DependencyUnavailable(w)
	} else {
		rejectUnavailable(w, r, "exchange", err)
	}
	return nil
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
	if s.settings.Scope == "" {
		return principal, true
	}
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
