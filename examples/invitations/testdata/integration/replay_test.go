//go:build integration

package integration_test

import (
	"net/http/httptest"
	"testing"
)

func TestCreateReplay(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, appPool(t, site.config))
	site.observe(t).requireEmpty(t)

	first := httptest.NewRecorder()
	api.ServeHTTP(first, site.createRequest(t, email))
	id := requireCreated(t, first)
	accepted := site.observe(t)
	if accepted.requireCreate(t) != id {
		t.Fatal("response differs from the accepted invitation")
	}

	replay := httptest.NewRecorder()
	api.ServeHTTP(replay, site.createRequest(t, email))
	if requireCreated(t, replay) != id {
		t.Fatal("replay changed the invitation ID")
	}
	accepted.requireSame(t, site.observe(t))
}
