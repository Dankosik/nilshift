package browser

import (
	"crypto/rand"
	"errors"
	"mime"
	"net/http"
	"net/url"
	"os"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/web"
)

func (s *Server) endSession(w http.ResponseWriter, r *http.Request) bool {
	if !s.checkCSRF(w, r, actionLogout) {
		return false
	}
	cookie, err := sessionCookie(r)
	state, stateErr := stateCookie(r)
	if err != nil || stateErr != nil {
		reject(w, r, actionLogout, http.StatusUnauthorized)
		return false
	}
	web.CloseUnread(w, r)
	pending := s.unsealState(state, loginFlow)
	if err := s.clearSessions(r.Context(), pending, cookie); err != nil {
		rejectErr(w, r, actionLogout, err)
		return false
	}
	sessionCookieKind.clear(w)
	record(r.Context(), actionLogout, outcomeAccepted)
	return true
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if !s.endSession(w, r) {
		return
	}
	authCookieKind.clear(w)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) logoutSSO(w http.ResponseWriter, r *http.Request) {
	if !s.endSession(w, r) {
		return
	}
	ep, err := s.trust.Endpoints(r.Context())
	if err != nil {
		authCookieKind.clear(w)
		rejectUnavailable(w, r, actionSSO, err)
		return
	}
	if ep.EndSessionURL == "" {
		authCookieKind.clear(w)
		redirectSeeOther(w, "/")
		return
	}
	state := rand.Text()
	if err := s.writeAuthCookie(w, authState{State: state, Flow: logoutFlow}); err != nil {
		authCookieKind.clear(w)
		reject(w, r, actionSSO, http.StatusServiceUnavailable)
		return
	}
	redirectSeeOther(w, s.endSessionURL(ep.EndSessionURL, state))
}

func (s *Server) endSessionURL(endpoint, state string) string {
	params := url.Values{
		"client_id":                {s.settings.ClientID},
		"post_logout_redirect_uri": {s.settings.Origin + signedOutPath},
		"state":                    {state},
	}
	return endpoint + "?" + params.Encode()
}

func (s *Server) signedOut(w http.ResponseWriter, r *http.Request) {
	if !web.NoBody(w, r) {
		return
	}
	if _, _, ok := s.verifyProviderReturn(r, logoutFlow); !ok {
		reject(w, r, actionSSO, http.StatusBadRequest)
		return
	}
	authCookieKind.clear(w)
	record(r.Context(), actionSSO, outcomeReturned)
	redirectSeeOther(w, "/")
}

func (s *Server) backchannel(w http.ResponseWriter, r *http.Request) {
	logoutToken, ok := parseLogoutToken(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	principal, err := s.trust.VerifyLogout(ctx, logoutToken, s.settings.ClientID)
	if err != nil {
		identity.RecordAuthSourceError(ctx, identity.AuthSourceFailure(err))
		rejectErr(w, r, actionBackchannel, err)
		return
	}
	if err := s.revokeSID(ctx, principal); err != nil {
		rejectErr(w, r, actionBackchannel, err)
		return
	}
	record(ctx, actionBackchannel, outcomeAccepted)
	w.WriteHeader(http.StatusOK)
}

func parseLogoutToken(w http.ResponseWriter, r *http.Request) (string, bool) {
	media, _, err := mime.ParseMediaType(singleValue(r.Header.Values("Content-Type")))
	if err != nil || media != "application/x-www-form-urlencoded" ||
		hasQuery(r.URL) ||
		r.ContentLength > BackchannelMaxBytes ||
		len(r.Header.Values("Content-Encoding")) != 0 ||
		r.Body == nil {
		reject(w, r, actionBackchannel, http.StatusBadRequest)
		return "", false
	}
	r.Body = http.MaxBytesReader(w, r.Body, BackchannelMaxBytes)
	err = r.ParseForm()
	if errors.Is(err, os.ErrDeadlineExceeded) {
		reject(w, r, actionBackchannel, http.StatusRequestTimeout)
		return "", false
	}
	logoutToken := singleValue(r.PostForm["logout_token"])
	if err != nil || len(r.PostForm) != 1 || logoutToken == "" {
		reject(w, r, actionBackchannel, http.StatusBadRequest)
		return "", false
	}
	return logoutToken, true
}
