package identitytest

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"example.com/backend/internal/platform/identity"
)

// Callback initiates GET /auth/login on site, authorizes the redirect at p,
// and returns the callback *http.Request carrying the login state cookies.
func (p *Provider) Callback(t testing.TB, site http.Handler, origin, subject, sid string) *http.Request {
	t.Helper()
	w := httptest.NewRecorder()
	site.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/auth/login", http.NoBody))
	if w.Code != http.StatusFound {
		t.Fatalf("start login: HTTP %d", w.Code)
	}
	callback := p.Authorize(t, w.Header().Get("Location"), subject, sid)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, callback, http.NoBody)
	for _, cookie := range w.Result().Cookies() {
		req.AddCookie(cookie)
	}
	return req
}

// Login runs a complete browser login flow against site and returns the issued
// identity.SessionCookie.
func (p *Provider) Login(t testing.TB, site http.Handler, origin, subject, sid string) *http.Cookie {
	t.Helper()
	w := httptest.NewRecorder()
	site.ServeHTTP(w, p.Callback(t, site, origin, subject, sid))
	return SessionCookie(t, w.Result())
}

// SessionCookie asserts a 303 See Other redirect to "/" and extracts the
// non-empty identity.SessionCookie from response.
func SessionCookie(t testing.TB, response *http.Response) *http.Cookie {
	t.Helper()
	if response.StatusCode != http.StatusSeeOther || response.Header.Get("Location") != "/" {
		t.Fatalf("callback: HTTP %d, want redirect to home", response.StatusCode)
	}
	for _, cookie := range response.Cookies() {
		if cookie.Name == identity.SessionCookie && cookie.Value != "" {
			return cookie
		}
	}
	t.Fatal("callback issued no session cookie")
	return nil
}

// LogoutRequest constructs a form-encoded POST /auth/backchannel-logout request
// carrying a signed logout token for subject and sid.
func (p *Provider) LogoutRequest(t testing.TB, origin, subject, sid string) *http.Request {
	t.Helper()
	token := p.SignLogout(t, map[string]any{"sub": subject, "sid": sid})
	body := url.Values{"logout_token": {token}}.Encode()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/auth/backchannel-logout", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return req
}
