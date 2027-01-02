package httpscheck

import (
	"errors"
	"io"
	"net/http"
	"net/url"

	"example.com/backend/internal/platform/service/endpoint"
)

var ErrURL = errors.New("invalid HTTPS base URL")

func ValidURL(u *url.URL) bool {
	return u != nil && u.Scheme == "https" && u.User == nil && u.Opaque == "" &&
		!u.OmitHost && u.Fragment == "" && u.RawFragment == "" && endpoint.ValidURLHost(u)
}

func CloseBody(body io.Closer) {
	if body != nil {
		_ = body.Close()
	}
}

func RoundTrip(base http.RoundTripper, req *http.Request) (*http.Response, error) {
	if !ValidURL(req.URL) {
		CloseBody(req.Body)
		return nil, ErrURL
	}
	if req.GetBody != nil {
		out := *req
		out.GetBody = nil
		req = &out
	}
	resp, err := base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		CloseBody(resp.Body)
		return nil, errors.New("unexpected HTTP protocol switch")
	}
	return resp, nil
}
