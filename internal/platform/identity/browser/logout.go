package browser

import (
	"crypto/rand"
	"errors"
	"mime"
	"net/http"
	"net/url"
	"os"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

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
	pending := s.readState(r, loginFlow)
	if err := s.clearSessions(r.Context(), pending, cookie); err != nil {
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
	if s.openState(r, one(query["state"]), logoutFlow) == nil {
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
