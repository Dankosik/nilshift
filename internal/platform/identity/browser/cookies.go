package browser

import (
	"encoding/base64"
	"encoding/json/v2"
	"math"
	"net/http"
	"strings"
	"time"

	"example.com/backend/internal/platform/identity"
)

const authCookie = "__Host-authorization"

type cookieKind struct {
	name     string
	sameSite http.SameSite
}

var (
	sessionCookieKind = cookieKind{name: identity.SessionCookie, sameSite: http.SameSiteStrictMode}
	authCookieKind    = cookieKind{name: authCookie, sameSite: http.SameSiteLaxMode}
)

func (c cookieKind) set(w http.ResponseWriter, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{ //nolint:gosec // G124: sets Secure, HttpOnly, and SameSite Strict (or Lax for OIDC redirect binding)
		Name:     c.name,
		Value:    value,
		Path:     "/",
		HttpOnly: true,
		Secure:   true,
		SameSite: c.sameSite,
		MaxAge:   maxAge,
	})
}

func (c cookieKind) clear(w http.ResponseWriter) {
	c.set(w, "", -1)
}

type authFlow bool

const (
	loginFlow  authFlow = false
	logoutFlow authFlow = true
)

type authState struct {
	State                     string   `json:"s"`
	Verifier                  string   `json:"v,omitempty"`
	Nonce                     string   `json:"n,omitempty"`
	Session                   string   `json:"session,omitempty"`
	Flow                      authFlow `json:"out,omitempty"`
	ExpiresAtUnixNano         int64    `json:"exp"`
	PreviousSessionCookieHash []byte   `json:"prev,omitempty"`
}

func (st authState) expiresAt() time.Time {
	return time.Unix(0, st.ExpiresAtUnixNano)
}

func (st authState) expired(now time.Time) bool {
	return !now.Before(st.expiresAt())
}

func (st authState) remaining(now time.Time) time.Duration {
	return max(0, st.expiresAt().Sub(now))
}

func (s *Server) sealState(st authState) (string, error) {
	st.ExpiresAtUnixNano = s.trust.Now().Add(s.settings.AttemptTTL).UnixNano()
	raw, err := json.Marshal(st)
	if err != nil {
		return "", err
	}
	ct := s.aeads[0].Seal(nil, nil, raw, s.aad) //nolint:gosec // G407: NewGCMWithRandomNonce requires nil nonce and generates a random nonce per Seal
	return base64.RawURLEncoding.EncodeToString(ct), nil
}

func (s *Server) writeAuthCookie(w http.ResponseWriter, st authState) error {
	sealed, err := s.sealState(st)
	if err != nil {
		return err
	}
	maxAge := max(1, int(math.Ceil(s.settings.AttemptTTL.Seconds())))
	authCookieKind.set(w, sealed, maxAge)
	return nil
}

func (s *Server) unsealState(value string, flow authFlow) *authState {
	if value == "" {
		return nil
	}
	ct, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil
	}
	for _, aead := range s.aeads {
		plain, err := aead.Open(nil, nil, ct, s.aad)
		if err != nil {
			continue
		}
		var st authState
		if json.Unmarshal(plain, &st) != nil || st.Flow != flow || st.State == "" || st.expired(s.trust.Now()) {
			return nil
		}
		if flow == loginFlow && st.Session == "" {
			return nil
		}
		return &st
	}
	return nil
}

func findCookie(r *http.Request, name string) (value string, present bool, err error) {
	lines := r.Header.Values("Cookie")
	if len(lines) == 0 {
		return "", false, nil
	}
	cookies, err := http.ParseCookie(strings.Join(lines, "; "))
	if err != nil {
		return "", false, identity.ErrInvalid
	}
	for _, cookie := range cookies {
		if cookie.Name != name {
			continue
		}
		if present {
			return "", false, identity.ErrInvalid
		}
		value, present = cookie.Value, true
	}
	return value, present, nil
}

func stateCookie(r *http.Request) (string, error) {
	value, _, err := findCookie(r, authCookie)
	return value, err
}

func sessionCookie(r *http.Request) (string, error) {
	if len(r.Header.Values("Authorization")) != 0 {
		return "", identity.ErrInvalid
	}
	value, present, err := findCookie(r, identity.SessionCookie)
	if err != nil || (present && value == "") {
		return "", identity.ErrInvalid
	}
	return value, nil
}
